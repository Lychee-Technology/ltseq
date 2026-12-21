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
//! values the rows use, a view array's bytes, and nothing that a NULL
//! hides ([`copied`]). The values kept of a
//! dictionary stay in its order, and batches of one dictionary share the
//! copy ([`compact_dictionaries`]). Batches of different ordered
//! dictionaries share one too, which ranks its values as each of them does
//! ([`SharedRanking`]), so an ordered dictionary ranks its values as before.
//! Where none can, they stay apart, in space that grows with the rows kept
//! ([`SharedRanking::apart`]); an ordered dictionary's flag is kept above the tail by [`KeepOrderedDictionaries`].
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

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use async_trait::async_trait;
use datafusion::arrow::array::{
    make_array, Array, ArrayData, ArrayRef, AsArray, RecordBatch, RecordBatchOptions, UInt64Array,
};
use datafusion::arrow::compute::{cast, interleave};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::error::ArrowError;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::config::ConfigOptions;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, DataFusionError, Result};
use datafusion::dataframe::DataFrame;
use datafusion::datasource::TableType;
use datafusion::execution::session_state::SessionState;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, LogicalPlan, SortExpr, TableProviderFilterPushDown};
use datafusion::physical_expr::expressions::Column as PhysicalColumn;
use datafusion::physical_expr::{
    create_physical_sort_expr, EquivalenceProperties, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    displayable, execute_stream_partitioned, ChildrenPropertiesMode, DisplayAs, DisplayFormatType,
    ExecutionPlan, Partitioning, PlanProperties, ReplaceChildrenOptions,
};
use futures_util::{stream, FutureExt, StreamExt, TryStreamExt};

use crate::error::LtseqError;
use crate::metadata::sort_specs_to_df_sort_exprs;
use crate::ops::copy_rows::{copied, Rows};
use crate::ops::in_place::InPlace;
use crate::rewrite_guard::StableOrderExec;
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
        // The tail's dictionaries are ordered where the input's are as it
        // returns them; the logical schema keeps the flag through a sort,
        // whose rows do not have it ([`KeepOrderedDictionaries`]).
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
    /// Each held batch is split on its own, and no two are joined: a batch's rows fit its types, but the rows of two may not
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
        // The held batches' columns, each compacted over all the batches and
        // dropped before the next is copied.
        let lengths: Vec<usize> = self.batches.iter().map(RecordBatch::num_rows).collect();
        let width = self.batches.front().map_or(0, RecordBatch::num_columns);
        let mut held: Vec<_> = self
            .batches
            .into_iter()
            .map(|batch| batch.into_parts().1.into_iter())
            .collect();
        // Arrow keeps a dictionary's ordered flag on the field.
        let ordered = |column: usize| {
            let mut fields = layout.iter().zip(schema.fields());
            fields.any(|(from, f)| *from == Some(column) && f.dict_is_ordered() == Some(true))
        };
        let columns = (0..width)
            .map(|column| {
                let arrays = held.iter_mut().filter_map(Iterator::next).collect();
                compact(arrays, ordered(column))
            })
            .collect::<Result<Vec<_>, _>>()?;

        let mut out = Vec::new();
        let step = batch_size.max(1);
        // The position of the next row among the last `n`.
        let mut position = 0;
        for (i, rows) in lengths.into_iter().enumerate() {
            let mut start = 0;
            while start < rows {
                let len = step.min(rows - start);
                let cut = layout
                    .iter()
                    .map(|column| match column {
                        Some(j) => columns[*j][i].slice(start, len),
                        None => Arc::new(UInt64Array::from_iter_values(
                            position as u64..(position + len) as u64,
                        )) as ArrayRef,
                    })
                    .collect();
                out.push(RecordBatch::try_new_with_options(
                    Arc::clone(schema),
                    cut,
                    &RecordBatchOptions::new().with_row_count(Some(len)),
                )?);
                start += len;
                position += len;
            }
        }
        Ok(out)
    }
}

/// A copy of each of `arrays`, one column's arrays in the batches held, in
/// buffers that hold their rows and no others, at every level (R1-F2).
///
/// A slice of an array shares its buffers, and so do the copies most
/// kernels make of one at some level: a dictionary's values stay whole
/// under a copy of its keys, and a view array's bytes under a copy of its
/// views. Others copy what no row shows, such as the elements a NULL list
/// stands for (R7-F1). [`copied`] does neither but for a dictionary's
/// values, which are copied here.
///
/// The arrays stay apart, but they are copied together so that those of one
/// dictionary keep one dictionary, and those of several `ordered` ones one
/// ranking ([`compact_dictionaries`]). `ordered` is the flag of the
/// column's field; the fields nested in its type hold their own.
fn compact(arrays: Vec<ArrayRef>, ordered: bool) -> Result<Vec<ArrayRef>, ArrowError> {
    let copies = arrays
        .into_iter()
        .map(|array| copied(&array, &Rows::first(array.len())))
        .collect::<Result<Vec<_>, _>>()?;
    own_dictionaries(copies, ordered)
}

/// `arrays`, which [`copied`] returned, with dictionaries of their own at
/// every level.
fn own_dictionaries(arrays: Vec<ArrayRef>, ordered: bool) -> Result<Vec<ArrayRef>, ArrowError> {
    let Some(data_type) = arrays.first().map(|array| array.data_type().clone()) else {
        return Ok(arrays);
    };
    if let DataType::Dictionary(key_type, _) = &data_type {
        return compact_dictionaries(&arrays, key_type, ordered);
    }
    if !holds_dictionary(&data_type) {
        return Ok(arrays);
    }
    let copies: Vec<ArrayData> = arrays.iter().map(|array| array.to_data()).collect();
    drop(arrays);
    let mut children = vec![Vec::new(); copies.len()];
    for (i, field) in nested_fields(&data_type).into_iter().enumerate() {
        let child = copies
            .iter()
            .map(|copy| make_array(copy.child_data()[i].clone()))
            .collect();
        let child = own_dictionaries(child, field.dict_is_ordered() == Some(true))?;
        for (children, child) in children.iter_mut().zip(child) {
            children.push(child.to_data());
        }
    }
    copies
        .into_iter()
        .zip(children)
        .map(|(copy, children)| {
            Ok(make_array(
                copy.into_builder().child_data(children).build()?,
            ))
        })
        .collect()
}

/// Whether `data_type` is a dictionary or holds one nested.
fn holds_dictionary(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Dictionary(_, _))
        || nested_fields(data_type)
            .into_iter()
            .any(|nested| holds_dictionary(nested.data_type()))
}

/// The fields nested directly in `data_type`, one for each child of an
/// array of that type, in their order.
fn nested_fields(data_type: &DataType) -> Vec<&Field> {
    match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => vec![field],
        DataType::Struct(fields) => fields.iter().map(|f| f.as_ref()).collect(),
        DataType::Union(fields, _) => fields.iter().map(|(_, f)| f.as_ref()).collect(),
        DataType::RunEndEncoded(run_ends, values) => vec![run_ends, values],
        _ => Vec::new(),
    }
}

/// `arrays` with new keys and, for values, the ones their rows use,
/// [`copied`], in the order the dictionary has them.
///
/// Arrays of one dictionary keep one, wherever they are among the others: a
/// copy for each run of them would hold a dictionary that alternates with
/// another once a batch (R5-F1). An `ordered` dictionary also ranks its
/// values by their index, and a reader that joins the arrays, as pandas
/// does, ranks the values of all of them in the order it meets them. So what
/// one array keeps depends on the others ([`kept_values`]).
///
/// The new numbers are kept in a map of the keys the rows use, not in a
/// table as long as the dictionary: the rows of a tail are few, and the
/// dictionary they come from can hold millions of values (R2-F2).
fn compact_dictionaries(
    arrays: &[ArrayRef],
    key_type: &DataType,
    ordered: bool,
) -> Result<Vec<ArrayRef>, ArrowError> {
    // The distinct dictionaries in the order they are met, and the one each
    // array has. Equal ones next to one another are one, and so are those
    // of the same buffers anywhere.
    let mut dictionaries: Vec<Dictionary> = Vec::new();
    let mut which = Vec::with_capacity(arrays.len());
    let mut known: HashMap<Vec<usize>, usize> = HashMap::new();
    for run in arrays.chunk_by(|a, b| {
        same_values(
            a.as_any_dictionary().values(),
            b.as_any_dictionary().values(),
        )
    }) {
        let values = run[0].as_any_dictionary().values();
        let mut buffers = Vec::new();
        identity(&values.to_data(), &mut buffers);
        let d = *known.entry(buffers).or_insert_with(|| {
            dictionaries.push(Dictionary {
                values: Arc::clone(values),
                used: Vec::new(),
            });
            dictionaries.len() - 1
        });
        let used: HashSet<usize> = run.iter().flat_map(used_keys).flatten().collect();
        dictionaries[d].used.extend(used);
        which.extend(std::iter::repeat_n(d, run.len()));
    }
    drop(known);
    for dictionary in &mut dictionaries {
        dictionary.used.sort_unstable();
        dictionary.used.dedup();
        dictionary.used.shrink_to_fit();
    }
    let kept = kept_values(&dictionaries, key_type, ordered)?;
    let values: Vec<ArrayData> = own_dictionaries(kept.values, false)?
        .iter()
        .map(|values| values.to_data())
        .collect();
    arrays
        .iter()
        .zip(which)
        .map(|(array, d)| {
            let new: UInt64Array = used_keys(array)
                .into_iter()
                .map(|key| key.map(|key| kept.numbers[d][&key]))
                .collect();
            Ok(make_array(
                cast(&new, key_type)?
                    .to_data()
                    .into_builder()
                    .data_type(array.data_type().clone())
                    .child_data(vec![values[kept.which[d]].clone()])
                    .build()?,
            ))
        })
        .collect()
}

/// A dictionary's values, and the indices of those the tail's rows use, in
/// increasing order.
struct Dictionary {
    values: ArrayRef,
    used: Vec<usize>,
}

/// What is kept of several dictionaries.
struct KeptValues {
    /// For each dictionary, the new numbers of the values its rows use, by
    /// their old ones.
    numbers: Vec<HashMap<usize, u64>>,
    /// For each dictionary, the one of `values` they number.
    which: Vec<usize>,
    values: Vec<ArrayRef>,
}

/// The values to keep of `dictionaries`, and their new numbers.
///
/// A dictionary without the ordered flag keeps the values its rows use, and
/// nothing more is asked of it. Ordered ones that differ were once compacted
/// the same way, and `[high]` of `low < medium < high` followed by `[low,
/// medium]` of `low < medium < high < extra` read as `high < low < medium`
/// (R4-F1). No rule for one dictionary at a time can prevent that, as the
/// ranking of `low` and `high` is in values that neither batch's rows use
/// together. So the ranking is taken from all of them at once
/// ([`SharedRanking`]), whatever else they hold:
///
/// - Where one order of the used values agrees with every dictionary and
///   they fit the key type, all share one dictionary in that order. Every
///   reader then ranks them the same, one that joins the batches (pandas, a
///   filter's output) or drops some included.
/// - Where they do not fit (R2-F1), or two dictionaries rank two of the
///   values in opposite ways, they stay apart, and each keeps values that
///   only other batches use, to rank them ([`SharedRanking::apart`]).
fn kept_values(
    dictionaries: &[Dictionary],
    key_type: &DataType,
    ordered: bool,
) -> Result<KeptValues, ArrowError> {
    if ordered && dictionaries.len() > 1 {
        let ranking = SharedRanking::new(dictionaries);
        return match ranking.one_dictionary(key_type)? {
            Some(kept) => Ok(kept),
            None => ranking.apart(),
        };
    }
    let mut kept = KeptValues {
        numbers: Vec::with_capacity(dictionaries.len()),
        which: (0..dictionaries.len()).collect(),
        values: Vec::with_capacity(dictionaries.len()),
    };
    for dictionary in dictionaries {
        let used = &dictionary.used;
        kept.numbers.push(used.iter().copied().zip(0..).collect());
        let used = used.iter().copied().collect();
        kept.values.push(copied(&dictionary.values, &used)?);
    }
    Ok(kept)
}

/// The distinct values the rows of a tail use of several ordered
/// dictionaries, to find each in the dictionaries whose rows do not use it.
///
/// Its space grows with the number of values each dictionary's rows use, not
/// with the dictionaries' lengths (R2-F2), nor with the used values each
/// dictionary holds: those are as many as the rows for every dictionary, so
/// a list of them for each, or of the pairs next to one another in some
/// dictionary, can be quadratic in the rows (R5-F1). Nor does it grow with
/// the bytes of any value, used or not: values are hashed and compared where
/// they are ([`InPlace`]), one at a time, and none is copied to look it up
/// (R6-F1).
struct SharedRanking<'a> {
    dictionaries: &'a [Dictionary],
    /// Each dictionary's values.
    values: Vec<InPlace<'a>>,
    hasher: RandomState,
    /// The last id of each hash of a used value.
    ids: HashMap<u64, usize>,
    /// For each id, the one before it whose value has the same hash.
    before: Vec<Option<usize>>,
    /// Where each id was first used: a dictionary and an index in it.
    places: Vec<(usize, usize)>,
    /// About how many bytes each id's value takes.
    sizes: Vec<usize>,
    /// Those of `sizes` that are more than [`SharedRanking::SMALL`].
    large: HashSet<usize>,
    /// The ids of each dictionary's used values, in the order of `used`.
    used: Vec<Vec<usize>>,
}

/// How far [`SharedRanking::order`] has read one dictionary.
struct Chain {
    /// The ids read and not yet passed, the next one last.
    ahead: Vec<usize>,
    /// The index of the next value to read.
    next: usize,
    /// The index after the last value to read.
    end: usize,
}

impl<'a> SharedRanking<'a> {
    /// The size of a value up to which it is hashed whatever its size is.
    const SMALL: usize = 64;
    /// How many ids [`SharedRanking::order`] holds of each dictionary.
    const AHEAD: usize = 16;
    /// How many bytes of values the dictionaries kept apart may hold
    /// whatever the rows use ([`SharedRanking::apart`]), and how many
    /// times the bytes the rows use of each.
    const LEAST_BYTES: usize = 64 << 10;
    const TIMES_USED: usize = 4;

    fn new(dictionaries: &'a [Dictionary]) -> Self {
        let mut ranking = SharedRanking {
            dictionaries,
            values: dictionaries
                .iter()
                .map(|dictionary| InPlace::new(dictionary.values.as_ref()))
                .collect(),
            hasher: RandomState::new(),
            ids: HashMap::new(),
            before: Vec::new(),
            places: Vec::new(),
            sizes: Vec::new(),
            large: HashSet::new(),
            used: Vec::with_capacity(dictionaries.len()),
        };
        for (d, dictionary) in dictionaries.iter().enumerate() {
            let used = dictionary.used.iter().map(|&index| {
                let hash = ranking.hash(d, index);
                ranking.hashed(hash, d, index).unwrap_or_else(|| {
                    let id = ranking.places.len();
                    ranking.before.push(ranking.ids.insert(hash, id));
                    ranking.places.push((d, index));
                    let size = ranking.values[d].size(index);
                    ranking.sizes.push(size);
                    if size > Self::SMALL {
                        ranking.large.insert(size);
                    }
                    id
                })
            });
            let used = used.collect();
            ranking.used.push(used);
        }
        ranking
    }

    fn hash(&self, d: usize, index: usize) -> u64 {
        let mut hasher = self.hasher.build_hasher();
        self.values[d].hash(index, &mut hasher);
        hasher.finish()
    }

    /// The id of the value at `index` in dictionary `d`, or `None` if no row
    /// uses that value. A large value that no used one is as long as is told
    /// by its size, without reading it.
    fn id(&self, d: usize, index: usize) -> Option<usize> {
        let size = self.values[d].size(index);
        if size > Self::SMALL && !self.large.contains(&size) {
            return None;
        }
        self.hashed(self.hash(d, index), d, index)
    }

    /// [`SharedRanking::id`] of a value whose hash is `hash`.
    fn hashed(&self, hash: u64, d: usize, index: usize) -> Option<usize> {
        let mut next = self.ids.get(&hash).copied();
        while let Some(id) = next {
            let (other, place) = self.places[id];
            if self.values[d].same(index, &self.values[other], place) {
                return Some(id);
            }
            next = self.before[id];
        }
        None
    }

    /// Calls `found` with the first index in dictionary `d` of each used
    /// value it holds, and its id, in the order of the dictionary.
    fn find(&self, d: usize, mut found: impl FnMut(usize, usize)) {
        let mut seen = vec![false; self.places.len()];
        let mut left = seen.len();
        for index in 0..self.dictionaries[d].values.len() {
            if left == 0 {
                break;
            }
            if let Some(id) = self.id(d, index) {
                if !std::mem::replace(&mut seen[id], true) {
                    found(index, id);
                    left -= 1;
                }
            }
        }
    }

    /// The first id of dictionary `d` that is not `placed`, in the order of
    /// its values from where `chain` is, or `None` at its end. It stays
    /// ahead in the chain.
    fn front(&self, d: usize, chain: &mut Chain, placed: &[bool]) -> Option<usize> {
        loop {
            while let Some(&id) = chain.ahead.last() {
                if !placed[id] {
                    return Some(id);
                }
                chain.ahead.pop();
            }
            if chain.next == chain.end {
                return None;
            }
            while chain.next < chain.end && chain.ahead.len() < Self::AHEAD {
                let id = self.id(d, chain.next);
                chain.ahead.extend(id);
                chain.next += 1;
            }
            chain.ahead.reverse();
        }
    }

    /// The ids in an order that agrees with every dictionary, or `None` if
    /// there is none. Two values no dictionary ranks, directly or through
    /// other used values, come in the order a reader of the whole
    /// dictionaries meets them, as far as the rest allows.
    ///
    /// Each dictionary is a chain of ids, and an id is next when it is at
    /// the front of every chain that holds it. The chains are read again as
    /// their fronts are placed, a few ids at a time, not held.
    fn order(&self) -> Option<Vec<usize>> {
        let values = self.places.len();
        // The place each id is met at, and how many dictionaries hold it.
        let mut met = vec![usize::MAX; values];
        let mut count = 0;
        let mut holders = vec![0_usize; values];
        let mut chains = Vec::with_capacity(self.dictionaries.len());
        for d in 0..self.dictionaries.len() {
            let mut end = 0;
            self.find(d, |index, id| {
                if met[id] == usize::MAX {
                    met[id] = count;
                    count += 1;
                }
                holders[id] += 1;
                end = index + 1;
            });
            chains.push(Chain {
                ahead: Vec::new(),
                next: 0,
                end,
            });
        }
        let mut placed = vec![false; values];
        // The chains each id is at the front of.
        let mut fronts: Vec<Vec<usize>> = vec![Vec::new(); values];
        let mut next = BinaryHeap::new();
        let mut order = Vec::with_capacity(values);
        let mut moved: Vec<usize> = (0..chains.len()).collect();
        loop {
            for d in moved {
                if let Some(id) = self.front(d, &mut chains[d], &placed) {
                    fronts[id].push(d);
                    if fronts[id].len() == holders[id] {
                        next.push(Reverse((met[id], id)));
                    }
                }
            }
            let Some(Reverse((_, id))) = next.pop() else {
                break;
            };
            placed[id] = true;
            order.push(id);
            moved = std::mem::take(&mut fronts[id]);
        }
        // The values of a cycle never come to the front of all their chains.
        (order.len() == values).then_some(order)
    }

    /// One dictionary of every used value and the numbers of each
    /// dictionary's, or `None` if the values do not fit one or have no
    /// [`SharedRanking::order`].
    fn one_dictionary(&self, key_type: &DataType) -> Result<Option<KeptValues>, ArrowError> {
        // `interleave` joins the dictionaries nested in the values by their
        // values, which would lose a ranking of theirs.
        if self.places.len() > key_capacity(key_type) || self.nests_dictionary() {
            return Ok(None);
        }
        let Some(order) = self.order() else {
            return Ok(None);
        };
        // The values first used in each dictionary, copied before they are
        // joined: `interleave` copies what a NULL in them hides (R7-F1).
        let mut firsts: Vec<Vec<usize>> = vec![Vec::new(); self.dictionaries.len()];
        let copies: Vec<(usize, usize)> = self
            .places
            .iter()
            .map(|&(d, index)| {
                firsts[d].push(index);
                (d, firsts[d].len() - 1)
            })
            .collect();
        let arrays = self
            .dictionaries
            .iter()
            .zip(firsts)
            .map(|(dictionary, first)| copied(&dictionary.values, &first.into_iter().collect()))
            .collect::<Result<Vec<_>, _>>()?;
        let arrays: Vec<&dyn Array> = arrays.iter().map(|array| array.as_ref()).collect();
        let places: Vec<(usize, usize)> = order.iter().map(|&id| copies[id]).collect();
        // Strings that fit their arrays apart can overflow the offsets of
        // one.
        let values = match interleave(&arrays, &places) {
            Err(ArrowError::OffsetOverflowError(_)) => return Ok(None),
            values => values?,
        };
        let mut rank = vec![0; order.len()];
        for (new, id) in order.into_iter().enumerate() {
            rank[id] = new as u64;
        }
        Ok(Some(KeptValues {
            numbers: (0..self.dictionaries.len())
                .map(|d| self.numbers(d, &rank))
                .collect(),
            which: vec![0; self.dictionaries.len()],
            values: vec![values],
        }))
    }

    /// What dictionaries that cannot share one keep. Each keeps a part of
    /// its values in its own order, so it fits its keys and ranks what it
    /// keeps as before.
    ///
    /// If that is little, each keeps every value it holds that any batch
    /// uses, and any of the batches, joined, rank as they did in the input.
    /// But that is up to a copy of all the used values for each dictionary,
    /// quadratic in the rows where most rows have a dictionary of their own
    /// (R5-F1), and the rankings of so many dictionaries that differ take
    /// that much space however they are written. Beyond a fixed multiple of
    /// what the rows use, a dictionary keeps only the values its own rows
    /// use and those that no dictionary before it holds. Each value is met
    /// first in one dictionary, so this adds each once, and a reader that
    /// joins all the batches still meets the values in the order it met
    /// them in the whole dictionaries. One that joins some of them may not.
    fn apart(&self) -> Result<KeptValues, ArrowError> {
        let used = self.used.iter().flatten().map(|&id| self.sizes[id]);
        let limit = Self::LEAST_BYTES + Self::TIMES_USED * used.sum::<usize>();
        match self.parts(true, limit)? {
            Some(kept) => Ok(kept),
            None => Ok(self
                .parts(false, usize::MAX)?
                .expect("no limit to go beyond")),
        }
    }

    /// The part of each dictionary that [`SharedRanking::apart`] keeps:
    /// every used value it holds, or those its rows use and those met first
    /// in it. `None` if the parts take more than about `limit` bytes.
    fn parts(&self, every: bool, limit: usize) -> Result<Option<KeptValues>, ArrowError> {
        let values = self.places.len();
        let mut kept = KeptValues {
            numbers: Vec::with_capacity(self.dictionaries.len()),
            which: Vec::with_capacity(self.dictionaries.len()),
            values: Vec::new(),
        };
        // Dictionaries that keep the same values in the same order share
        // them, but for values that hold a dictionary, which can rank its
        // own in another order.
        let shares = !self.nests_dictionary();
        let mut parts: HashMap<Box<[usize]>, usize> = HashMap::new();
        let mut size = 0;
        let mut met = vec![false; values];
        // The last dictionary whose rows use each id.
        let mut user = vec![usize::MAX; values];
        let mut number = vec![0; values];
        for (d, dictionary) in self.dictionaries.iter().enumerate() {
            for &id in &self.used[d] {
                user[id] = d;
            }
            let mut part = Vec::new();
            let mut indices = Vec::new();
            self.find(d, |index, id| {
                let first = !std::mem::replace(&mut met[id], true);
                if every || first || user[id] == d {
                    number[id] = part.len() as u64;
                    part.push(id);
                    indices.push(index);
                }
            });
            kept.numbers.push(self.numbers(d, &number));
            if let Some(&same) = parts.get(part.as_slice()).filter(|_| shares) {
                kept.which.push(same);
                continue;
            }
            size += part.iter().map(|&id| self.sizes[id]).sum::<usize>();
            if size > limit {
                return Ok(None);
            }
            kept.which.push(kept.values.len());
            if shares {
                parts.insert(part.into_boxed_slice(), kept.values.len());
            }
            let indices = indices.into_iter().collect();
            kept.values.push(copied(&dictionary.values, &indices)?);
        }
        Ok(Some(kept))
    }

    /// The new numbers of the values that the rows of dictionary `d` use, by
    /// their old ones, given the new number of each id.
    fn numbers(&self, d: usize, number: &[u64]) -> HashMap<usize, u64> {
        let new = self.used[d].iter().map(|&id| number[id]);
        self.dictionaries[d].used.iter().copied().zip(new).collect()
    }

    /// Whether the dictionaries' values hold a dictionary.
    fn nests_dictionary(&self) -> bool {
        holds_dictionary(self.dictionaries[0].values.data_type())
    }
}

/// How many values a dictionary with keys of `key_type` can number.
fn key_capacity(key_type: &DataType) -> usize {
    match key_type {
        DataType::Int8 => 1 << 7,
        DataType::UInt8 => 1 << 8,
        DataType::Int16 => 1 << 15,
        DataType::UInt16 => 1 << 16,
        DataType::Int32 => 1 << 31,
        _ => usize::MAX,
    }
}

/// Whether two dictionaries hold the same values in the same order: most
/// often the same buffers, which batches cut from one array share.
fn same_values(a: &ArrayRef, b: &ArrayRef) -> bool {
    a.len() == b.len() && {
        let (a, b) = (a.to_data(), b.to_data());
        a.ptr_eq(&b) || a == b
    }
}

/// Where `data`'s buffers are, at every level: the same for two arrays of
/// one type only if they are the same values in the same memory.
fn identity(data: &ArrayData, out: &mut Vec<usize>) {
    out.extend([data.len(), data.offset()]);
    if let Some(nulls) = data.nulls() {
        out.extend([nulls.buffer().as_ptr() as usize, nulls.offset()]);
    }
    for buffer in data.buffers() {
        out.extend([buffer.as_ptr() as usize, buffer.len()]);
    }
    for child in data.child_data() {
        identity(child, out);
    }
}

/// The index into its dictionary's values of each row of a dictionary
/// array, or `None` where the key is NULL.
fn used_keys(array: &ArrayRef) -> Vec<Option<usize>> {
    let dictionary = array.as_any_dictionary();
    // `normalized_keys` panics on a dictionary of no values, whose keys
    // are all NULL.
    if dictionary.values().is_empty() {
        return vec![None; array.len()];
    }
    let keys = dictionary.keys();
    dictionary
        .normalized_keys()
        .into_iter()
        .enumerate()
        .map(|(row, key)| keys.is_valid(row).then_some(key))
        .collect()
}

/// Keeps a tail's dictionaries as the tail returns them through the
/// operators that pass its rows on (R3-F1). It runs last and does two things.
///
/// It restores a dictionary column's ordered flag. DataFusion's
/// `ProjectionExec` builds each output field anew from its name, type,
/// nullability and metadata, which leaves out `dict_is_ordered`: Arrow keeps
/// that on the field, not in the type, so only a field nested in a type
/// keeps it. A tail always has such a projection above it, the one that
/// drops the position ([`tail_impl`]), so its ordered dictionaries came back
/// unordered where the same rows of a `slice` did not. The rule puts a
/// [`KeepOrderedExec`] over each projection that lost the flag of a column
/// it only picks or renames. It does so over a tail's rows only: a sort's
/// projection loses the flag as well, but DataFusion's sort joins the
/// dictionaries of its input's batches into one that can hold a value
/// several times, in no order the flag could stand for.
///
/// It also keeps rows that hold a dictionary on the tail's one partition. To
/// filter them on several, DataFusion deals them out and merges them again
/// by their position, and Arrow's `interleave`, which the merge uses, joins
/// the dictionary of every batch it reads, the same one included: `low <
/// medium < high` came back as those three values over and over, which no
/// ranking can be read from and pandas refuses, and chunks whose
/// dictionaries do not fit one (R2-F1) failed.
#[derive(Debug)]
pub(crate) struct KeepOrderedDictionaries;

impl PhysicalOptimizerRule for KeepOrderedDictionaries {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            if let Some(repartition) = node.downcast_ref::<RepartitionExec>() {
                let input = repartition.input();
                let deals_out =
                    matches!(repartition.partitioning(), Partitioning::RoundRobinBatch(_));
                let dictionary = |f: &Arc<Field>| holds_dictionary(f.data_type());
                if deals_out
                    && input.schema().fields().iter().any(dictionary)
                    && returns_a_tails_rows(input)
                {
                    return Ok(Transformed::yes(Arc::clone(input)));
                }
                return Ok(Transformed::no(node));
            }
            let Some(projection) = node.downcast_ref::<ProjectionExec>() else {
                return Ok(Transformed::no(node));
            };
            let input = projection.input().schema();
            let schema = node.schema();
            let mut lost = false;
            let fields: Vec<Field> = projection
                .expr()
                .iter()
                .zip(schema.fields())
                .map(|(expr, field)| {
                    let ordered = expr
                        .expr
                        .downcast_ref::<PhysicalColumn>()
                        .is_some_and(|c| input.field(c.index()).dict_is_ordered() == Some(true));
                    lost |= ordered;
                    let field = field.as_ref().clone();
                    if ordered {
                        field.with_dict_is_ordered(true)
                    } else {
                        field
                    }
                })
                .collect();
            if !lost || !returns_a_tails_rows(projection.input()) {
                return Ok(Transformed::no(node));
            }
            let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
            let kept: Arc<dyn ExecutionPlan> = Arc::new(KeepOrderedExec::try_new(node, schema)?);
            Ok(Transformed::yes(kept))
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "ltseq_keep_ordered_dictionaries"
    }

    // The flag it restores is part of the schema.
    fn schema_check(&self) -> bool {
        false
    }
}

/// Whether `plan` returns rows of a [`TailExec`] on its one partition, passed
/// on or left out by the operators between: none that sorts, joins or
/// repartitions them.
fn returns_a_tails_rows(mut plan: &Arc<dyn ExecutionPlan>) -> bool {
    loop {
        if plan.downcast_ref::<TailExec>().is_some() {
            return true;
        }
        let passes_rows = plan.downcast_ref::<ProjectionExec>().is_some()
            || plan.downcast_ref::<KeepOrderedExec>().is_some()
            || plan.downcast_ref::<StableOrderExec>().is_some()
            || plan.downcast_ref::<FilterExec>().is_some()
            || plan.downcast_ref::<CooperativeExec>().is_some()
            || plan.downcast_ref::<GlobalLimitExec>().is_some()
            || plan.downcast_ref::<LocalLimitExec>().is_some()
            || plan.downcast_ref::<CoalescePartitionsExec>().is_some()
            || plan.downcast_ref::<SortPreservingMergeExec>().is_some();
        match plan.children().first() {
            Some(child) if passes_rows => plan = child,
            _ => return false,
        }
    }
}

/// Its input's batches in `schema`, which is the input's but for the ordered
/// flags of its dictionaries ([`KeepOrderedDictionaries`]).
#[derive(Debug)]
struct KeepOrderedExec {
    input: Arc<dyn ExecutionPlan>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl KeepOrderedExec {
    fn try_new(input: Arc<dyn ExecutionPlan>, schema: SchemaRef) -> Result<Self> {
        let properties = input.properties().as_ref().clone();
        let equivalences = properties
            .eq_properties
            .clone()
            .with_new_schema(Arc::clone(&schema))?;
        Ok(KeepOrderedExec {
            input,
            schema,
            properties: Arc::new(properties.with_eq_properties(equivalences)),
        })
    }
}

impl DisplayAs for KeepOrderedExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let ordered: Vec<&str> = self
            .schema
            .fields()
            .iter()
            .filter(|field| field.dict_is_ordered() == Some(true))
            .map(|field| field.name().as_str())
            .collect();
        write!(f, "KeepOrderedExec: [{}]", ordered.join(", "))
    }
}

impl ExecutionPlan for KeepOrderedExec {
    fn name(&self) -> &str {
        "KeepOrderedExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(KeepOrderedExec::try_new(
            children.swap_remove(0),
            Arc::clone(&self.schema),
        )?))
    }

    #[allow(deprecated)]
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = Arc::clone(&self.schema);
        let batches = self.input.execute(partition, context)?.map(move |batch| {
            let (_, columns, rows) = batch?.into_parts();
            Ok(RecordBatch::try_new_with_options(
                Arc::clone(&schema),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(rows)),
            )?)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        )))
    }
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

    /// [`compact`] of one array.
    fn compact_one(array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
        Ok(compact(vec![Arc::clone(array)], false)?.remove(0))
    }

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
        let compacted = compact_one(&column.slice(1, 5)).expect("compact");
        let dictionary = compacted.as_any_dictionary();
        // "a", the NULL value and "d", in the dictionary's order (R3-F1);
        // "c" is unused.
        let values = dictionary.values().as_string::<i32>();
        assert_eq!(
            values.iter().collect::<Vec<_>>(),
            vec![Some("a"), None, Some("d")]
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
        let compacted = compact_one(&empty).expect("compact");
        assert_eq!(compacted.to_data(), empty.to_data());
    }

    /// The values kept of a dictionary stay in its order, and batches of one
    /// dictionary, or of equal ones, share the values kept, at the top and
    /// below a list and a struct: numbered by first use and apart, `low <
    /// medium < high` came back as `[high]`, `[medium, low]` (R3-F1). One
    /// that ranks the values the other way stays apart; where the flag says
    /// that a rank means something, it also keeps the values the others use,
    /// so that a reader joining them ranks all as in the input (R4-F1).
    #[test]
    fn batches_of_one_dictionary_keep_its_order_in_one_dictionary() {
        use datafusion::arrow::array::{DictionaryArray, Int8Array, StringArray};
        use datafusion::arrow::datatypes::Int8Type;
        let ranked = || ["none", "low", "unused", "medium", "high", "top"];
        let dictionary = |keys: Vec<Option<i8>>, values: Vec<&str>| -> ArrayRef {
            Arc::new(
                DictionaryArray::<Int8Type>::try_new(
                    Int8Array::from(keys),
                    Arc::new(StringArray::from(values)),
                )
                .expect("dictionary"),
            )
        };
        let kept = |column: &ArrayRef| -> Vec<String> {
            let d = inner(column);
            let values = Arc::clone(d.as_any_dictionary().values());
            let values = values.as_string::<i32>();
            values.iter().flatten().map(str::to_string).collect()
        };
        let whole = dictionary(
            vec![Some(0), Some(4), Some(4), None, Some(3), Some(1)],
            ranked().into(),
        );
        // Equal to the first one's values, in buffers of its own.
        let equal = dictionary(vec![Some(1), Some(4)], ranked().into());
        // The same values ranked the other way: a dictionary of its own.
        let reversed = dictionary(vec![Some(1), Some(4)], ranked().into_iter().rev().collect());
        for (i, ordered) in (0..3).flat_map(|i| [(i, false), (i, true)]) {
            let nest = |d: &ArrayRef| Arc::clone(&nest(d, ordered)[i]);
            let arrays = vec![
                nest(&whole).slice(1, 2),
                nest(&whole).slice(3, 3),
                nest(&equal).slice(0, 2),
                nest(&reversed).slice(0, 2),
            ];
            let compacted = compact(arrays.clone(), ordered).expect("compact");
            assert_eq!(compacted.len(), arrays.len());
            for (new, old) in compacted.iter().zip(&arrays) {
                assert_eq!(new.to_data(), old.to_data(), "{i}");
            }
            for column in &compacted[..3] {
                assert_eq!(kept(column), ["low", "medium", "high"], "{i}");
            }
            let apart: &[&str] = if ordered {
                &["high", "medium", "low"]
            } else {
                &["high", "low"]
            };
            assert_eq!(kept(&compacted[3]), apart, "{i}");
        }
    }

    /// `d` at the top, in lists of one element and in a struct; the nested
    /// ones with the `ordered` flag on their field.
    fn nest(d: &ArrayRef, ordered: bool) -> [ArrayRef; 3] {
        use datafusion::arrow::array::{ListArray, StructArray};
        let offsets = datafusion::arrow::buffer::OffsetBuffer::from_lengths(vec![1; d.len()]);
        let field = |name: &str| {
            let field = Field::new(name, d.data_type().clone(), true);
            Arc::new(field.with_dict_is_ordered(ordered))
        };
        [
            Arc::clone(d),
            Arc::new(ListArray::new(field("item"), offsets, Arc::clone(d), None)),
            Arc::new(StructArray::from(vec![(field("d"), Arc::clone(d))])),
        ]
    }

    /// The dictionary array of a column that [`nest`] made.
    fn inner(column: &ArrayRef) -> ArrayRef {
        match column.data_type() {
            DataType::List(_) => Arc::clone(column.as_list::<i32>().values()),
            DataType::Struct(_) => Arc::clone(column.as_struct().column(0)),
            _ => Arc::clone(column),
        }
    }

    /// An ordered dictionary ranks the values of a tail as its input does,
    /// whatever its batches' dictionaries hold besides (R4-F1).
    ///
    /// Random dictionaries of up to 128 values, `Int8` keys and rows that use
    /// a few of the values, so that most dictionaries differ in values no row
    /// uses. In the compatible cases each is a part of one order, so any two
    /// agree on what they share; in the others each has an order of its own.
    /// Checked for each case, at the top and nested:
    ///
    /// - the rows are unchanged, and no batch keeps a value that no row uses;
    /// - each batch ranks the values it keeps as its own dictionary did;
    /// - compatible dictionaries whose used values fit the keys share one;
    /// - where they stay apart, a reader that joins the batches, as pandas
    ///   does, ranks the values as it did in the input.
    #[test]
    fn ordered_dictionaries_that_differ_rank_the_values_kept_as_before() {
        use datafusion::arrow::array::{DictionaryArray, Int8Array, StringArray};
        use datafusion::arrow::datatypes::Int8Type;
        // xorshift: the cases are the same in every run.
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut random = move |below: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % below as u64) as usize
        };
        let words = |column: &ArrayRef| -> Vec<String> {
            let values = Arc::clone(inner(column).as_any_dictionary().values());
            let values = values.as_string::<i32>();
            values.iter().flatten().map(str::to_string).collect()
        };
        // What a reader that joins the batches makes of their dictionaries.
        let joined = |dictionaries: &[Vec<String>]| -> Vec<String> {
            let mut met = HashSet::new();
            let all = dictionaries.iter().flatten();
            all.filter(|word| met.insert(*word)).cloned().collect()
        };
        let agree = |order: &[String], part: &[String]| {
            let shared: Vec<_> = order.iter().filter(|word| part.contains(word)).collect();
            shared == part.iter().collect::<Vec<_>>()
        };
        let (mut one, mut full, mut opposed) = (0, 0, 0);
        for case in 0..400 {
            let compatible = case % 4 != 0;
            // Few values, or more than one dictionary's keys can number.
            let (size, rows, least) = [(6, 3, 1), (12, 4, 1), (300, 250, 80)][case % 3];
            let mut arrays = Vec::new();
            for _ in 0..2 + random(4) {
                let mut dictionary: Vec<usize> = (0..size).collect();
                let length = least + random(size.min(128) - least + 1);
                while dictionary.len() > length {
                    dictionary.remove(random(dictionary.len()));
                }
                if !compatible {
                    for i in (1..length).rev() {
                        dictionary.swap(i, random(i + 1));
                    }
                }
                let keys = (0..1 + random(rows))
                    .map(|_| (random(9) > 0).then(|| random(length) as i8))
                    .collect::<Int8Array>();
                let values = dictionary.iter().map(|word| format!("word {word}"));
                let values = Arc::new(StringArray::from_iter_values(values));
                arrays.push(Arc::new(
                    DictionaryArray::<Int8Type>::try_new(keys, values).expect("dictionary"),
                ) as ArrayRef);
            }
            let used: HashSet<String> = arrays
                .iter()
                .flat_map(|array| {
                    let words = words(array);
                    used_keys(array)
                        .into_iter()
                        .flatten()
                        .map(move |key| words[key].clone())
                })
                .collect();
            // The part of each input dictionary that some row uses.
            let before: Vec<Vec<String>> = arrays
                .iter()
                .map(|array| {
                    let mut words = words(array);
                    words.retain(|word| used.contains(word));
                    words
                })
                .collect();
            for level in 0..3 {
                let columns: Vec<ArrayRef> = arrays
                    .iter()
                    .map(|array| Arc::clone(&nest(array, true)[level]))
                    .collect();
                let compacted = compact(columns.clone(), true).expect("compact");
                assert_eq!(compacted.len(), columns.len());
                for (new, old) in compacted.iter().zip(&columns) {
                    assert_eq!(new.data_type(), old.data_type(), "case {case}");
                    assert_eq!(new.to_data(), old.to_data(), "case {case}");
                }
                let after: Vec<Vec<String>> = compacted.iter().map(words).collect();
                assert!(after.iter().flatten().all(|word| used.contains(word)));
                for (after, before) in after.iter().zip(&before) {
                    assert!(agree(after, before), "case {case}: {before:?} {after:?}");
                }
                let shared = after.iter().all(|words| words.len() == used.len())
                    && after.iter().all(|words| *words == after[0]);
                if compatible && used.len() <= 128 {
                    assert!(shared, "case {case}: {before:?} {after:?}");
                }
                if !shared {
                    assert_eq!(joined(&after), joined(&before), "case {case}");
                }
                one += usize::from(shared);
                full += usize::from(!shared && used.len() > 128);
                opposed += usize::from(!shared && used.len() <= 128);
            }
        }
        // Each way was taken often.
        assert!(
            one > 100 && full > 100 && opposed > 100,
            "{one} {full} {opposed}"
        );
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
            let (peak, compacted) = counting::peak_since(|| compact_one(&rows).expect("compact"));
            assert_eq!(compacted.to_data(), rows.to_data(), "{what}");
            let result = compacted.get_array_memory_size();
            // The old table alone was 64 MB.
            assert!(
                peak.saturating_sub(result) < 16 << 10,
                "{what}: {peak} bytes at the peak, {result} in the result"
            );
        }
    }

    /// Finding the values one batch uses in the ordered dictionary of
    /// another reads it a value at a time (R4-F1, R2-F2): two dictionaries of
    /// a million values that differ in one take a few kilobytes.
    #[test]
    fn ranking_two_ordered_dictionaries_takes_no_space_for_their_values() {
        use datafusion::arrow::array::{DictionaryArray, Int32Array};
        use datafusion::arrow::datatypes::Int32Type;
        const VALUES: usize = 1_000_000;
        let dictionary = |keys: Vec<i32>, values: usize| -> ArrayRef {
            let values = Int64Array::from_iter_values(0..values as i64);
            Arc::new(
                DictionaryArray::<Int32Type>::try_new(Int32Array::from(keys), Arc::new(values))
                    .expect("dictionary"),
            )
        };
        let last = VALUES as i32 - 1;
        let arrays = [
            dictionary(vec![last, 7], VALUES),
            dictionary(vec![last / 2, 0], VALUES + 1),
        ];
        for level in 0..3 {
            let columns: Vec<ArrayRef> = arrays
                .iter()
                .map(|array| Arc::clone(&nest(array, true)[level]))
                .collect();
            let given = columns.clone();
            let (peak, compacted) = counting::peak_since(|| compact(given, true).expect("compact"));
            for (new, old) in compacted.iter().zip(&columns) {
                assert_eq!(new.to_data(), old.to_data(), "{level}");
                let dictionary = inner(new);
                let values = dictionary.as_any_dictionary().values();
                let values = values.as_primitive::<datafusion::arrow::datatypes::Int64Type>();
                let ranked = [0, 7, i64::from(last / 2), i64::from(last)];
                assert_eq!(values.values(), &ranked, "{level}");
            }
            // The values of one dictionary alone are 8 MB.
            assert!(peak < 16 << 10, "{level}: {peak} bytes at the peak");
        }
    }

    /// Ranking ordered dictionaries copies no value to compare it: 1,023
    /// unused values of 128 KB each, which share one buffer of that size,
    /// took 137 MB while each chunk's one row uses a value of one byte
    /// (R6-F1). For string, binary and list views, and string views in lists;
    /// with the dictionaries in one order, of no common value (the review's)
    /// and in opposite orders, which stay apart; at the top and nested.
    #[test]
    fn ranking_ordered_dictionaries_takes_no_space_for_the_bytes_of_their_values() {
        use datafusion::arrow::array::{
            make_view, BinaryViewArray, DictionaryArray, Int32Array, ListArray, ListViewArray,
            StringViewArray, UInt8Array,
        };
        use datafusion::arrow::buffer::{Buffer, OffsetBuffer};
        use datafusion::arrow::datatypes::Int32Type;
        const LONG: usize = 128 << 10;
        let bytes = [&[b'x'; LONG][..], b"aby"].concat();
        let (shared, elements) = (
            Buffer::from(bytes.as_slice()),
            Arc::new(UInt8Array::from(bytes.clone())) as ArrayRef,
        );
        // The values at `spans` of the shared bytes.
        let values = |kind: &str, spans: &[(usize, usize)]| -> ArrayRef {
            let views = spans
                .iter()
                .map(|&(start, len)| make_view(&bytes[start..start + len], 0, start as u32));
            let views = views.collect();
            let strings = |views| StringViewArray::new(views, vec![shared.clone()], None);
            match kind {
                "strings" => Arc::new(strings(views)),
                "binary" => Arc::new(BinaryViewArray::new(views, vec![shared.clone()], None)),
                "list views" => Arc::new(ListViewArray::new(
                    Arc::new(Field::new_list_field(DataType::UInt8, true)),
                    spans.iter().map(|span| span.0 as i32).collect(),
                    spans.iter().map(|span| span.1 as i32).collect(),
                    Arc::clone(&elements),
                    None,
                )),
                _ => Arc::new(ListArray::new(
                    Arc::new(Field::new_list_field(DataType::Utf8View, true)),
                    OffsetBuffer::from_lengths(vec![1; spans.len()]),
                    Arc::new(strings(views)),
                    None,
                )),
            }
        };
        let (a, b, y) = ((LONG, 1), (LONG + 1, 1), (LONG + 2, 1));
        let long = |rest: &[(usize, usize)]| -> Vec<(usize, usize)> {
            let long = (0..1023).map(|i| (0, LONG - i));
            long.chain(rest.iter().copied()).collect()
        };
        // Each chunk's dictionary, the key of its one row and what is kept.
        let cases = [
            (long(&[y]), 1023, vec![a, b], 1, vec![y, b], vec![y, b]),
            (long(&[y, b]), 1024, vec![a, y], 1, vec![y, b], vec![y, b]),
            (
                long(&[y, b]),
                1023,
                vec![b, a, y],
                0,
                vec![y, b],
                vec![b, y],
            ),
        ];
        for kind in ["strings", "binary", "list views", "strings in lists"] {
            // Nor does a value as long as a used one, which is read.
            let two = values(kind, &[(0, LONG), (1, LONG)]);
            let (space, ()) = counting::peak_since(|| {
                let values = InPlace::new(two.as_ref());
                let mut hasher = std::hash::DefaultHasher::new();
                values.hash(0, &mut hasher);
                assert!(values.same(0, &values, 0) && !values.same(0, &values, 1));
                assert_eq!(values.size(0), values.size(1));
            });
            assert!(space < 1 << 10, "{kind}: {space} bytes for a value");
            for (case, (first, i, second, j, kept, kept_second)) in cases.iter().enumerate() {
                let chunk = |spans: &[(usize, usize)], key: i32| -> ArrayRef {
                    let keys = Int32Array::from(vec![key]);
                    let values = values(kind, spans);
                    Arc::new(DictionaryArray::<Int32Type>::try_new(keys, values).expect("keys"))
                };
                let arrays = [chunk(first, *i), chunk(second, *j)];
                for level in 0..3 {
                    let what = format!("{kind} {case} {level}");
                    let columns: Vec<ArrayRef> = arrays
                        .iter()
                        .map(|array| Arc::clone(&nest(array, true)[level]))
                        .collect();
                    let given = columns.clone();
                    let (peak, compacted) =
                        counting::peak_since(|| compact(given, true).expect("compact"));
                    // A quarter of the longest value.
                    assert!(peak < LONG / 4, "{what}: {peak} bytes at the peak");
                    for (new, old) in compacted.iter().zip(&columns) {
                        assert_eq!(new.to_data(), old.to_data(), "{what}");
                    }
                    for (new, kept) in compacted.iter().zip([kept, kept_second]) {
                        let new = inner(new);
                        let new = new.as_any_dictionary().values().to_data();
                        assert_eq!(new, values(kind, kept).to_data(), "{what}");
                    }
                }
            }
        }
    }

    /// A NULL can stand for any part of the values below it, and the copy of
    /// a tail's rows took that part once for each row: 64 NULL list views of
    /// a whole child of 100,000 numbers came back as 51 MB (R7-F1). Rows of
    /// 64 values that a NULL hides take a few kilobytes, at the peak and in
    /// the result: hidden by their own NULL, by that of a struct, a
    /// fixed-size list or a list view around them, by the type ids of a
    /// sparse union and in the values of ordered dictionaries that are joined.
    #[test]
    fn values_that_a_null_hides_take_no_space() {
        use datafusion::arrow::array::{
            BinaryArray, DictionaryArray, FixedSizeListArray, Int32Array, LargeListViewArray,
            LargeStringArray, ListArray, ListViewArray, MapArray, StringArray, StringViewArray,
            StructArray, UnionArray,
        };
        use datafusion::arrow::buffer::{Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
        use datafusion::arrow::datatypes::{Int32Type, UnionFields};
        const VALUES: usize = 100_000;
        const N: usize = 64;
        let item = |t: &DataType| Arc::new(Field::new("item", t.clone(), true));
        let numbers: ArrayRef = Arc::new(Int64Array::from_iter_values(0..VALUES as i64));
        let none = || Some(NullBuffer::new_null(N));
        // Every row all of the values, or a share of them where two rows
        // cannot have the same.
        let share = VALUES / N;
        let shares = || OffsetBuffer::<i32>::from_lengths(vec![share; N]);
        let text = "x".repeat(VALUES);
        let columns = |nulls: &dyn Fn() -> Option<NullBuffer>| -> Vec<(&str, ArrayRef)> {
            let entries = StructArray::from(vec![
                (
                    Arc::new(Field::new("keys", DataType::Int64, false)),
                    Arc::clone(&numbers),
                ),
                (item(&DataType::Int64), Arc::clone(&numbers)),
            ]);
            let view = datafusion::arrow::array::make_view(text.as_bytes(), 0, 0);
            vec![
                (
                    "list view",
                    Arc::new(ListViewArray::new(
                        item(&DataType::Int64),
                        vec![0; N].into(),
                        vec![VALUES as i32; N].into(),
                        Arc::clone(&numbers),
                        nulls(),
                    )),
                ),
                (
                    "large list view",
                    Arc::new(LargeListViewArray::new(
                        item(&DataType::Int64),
                        vec![0; N].into(),
                        vec![VALUES as i64; N].into(),
                        Arc::clone(&numbers),
                        nulls(),
                    )),
                ),
                (
                    "string view",
                    Arc::new(StringViewArray::new(
                        vec![view; N].into(),
                        vec![Buffer::from(text.as_bytes())],
                        nulls(),
                    )),
                ),
                (
                    "list",
                    Arc::new(ListArray::new(
                        item(&DataType::Int64),
                        shares(),
                        numbers.slice(0, share * N),
                        nulls(),
                    )),
                ),
                (
                    "map",
                    Arc::new(MapArray::new(
                        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
                        shares(),
                        entries.slice(0, share * N),
                        nulls(),
                        false,
                    )),
                ),
                (
                    "string",
                    Arc::new(StringArray::new(
                        shares(),
                        Buffer::from(text.as_bytes()),
                        nulls(),
                    )),
                ),
                (
                    "large string",
                    Arc::new(LargeStringArray::new(
                        OffsetBuffer::from_lengths(vec![share; N]),
                        Buffer::from(text.as_bytes()),
                        nulls(),
                    )),
                ),
                (
                    "binary",
                    Arc::new(BinaryArray::new(
                        shares(),
                        Buffer::from(text.as_bytes()),
                        nulls(),
                    )),
                ),
            ]
        };
        let check = |what: String, arrays: Vec<ArrayRef>, ordered: bool| {
            let given = arrays.clone();
            let (peak, copies) = counting::peak_since(|| compact(given, ordered).expect("compact"));
            for (copy, array) in copies.iter().zip(&arrays) {
                assert_eq!(copy.data_type(), array.data_type(), "{what}");
                copy.to_data().validate_full().expect("valid");
                let (new, old) = (InPlace::new(copy), InPlace::new(array));
                assert!((0..array.len()).all(|i| new.same(i, &old, i)), "{what}");
                let mut kept = Vec::new();
                allocations(&copy.to_data(), &mut kept);
                let kept: usize = kept.iter().map(|(_, len)| len).sum();
                assert!(kept < 8 << 10, "{what}: {kept} bytes in the result");
            }
            // The smallest of the hidden values are 100 KB.
            assert!(peak < 48 << 10, "{what}: {peak} bytes at the peak");
        };
        for (what, column) in columns(&none) {
            check(format!("NULL {what}"), vec![column], false);
        }
        for (what, column) in columns(&|| None) {
            let data_type = column.data_type().clone();
            let field = item(&data_type);
            let structs = |nulls| -> ArrayRef {
                let fields = vec![Arc::clone(&field)].into();
                Arc::new(StructArray::new(fields, vec![Arc::clone(&column)], nulls))
            };
            check(format!("{what} in struct"), vec![structs(none())], false);
            let pairs = FixedSizeListArray::new(
                Arc::clone(&field),
                2,
                Arc::clone(&column),
                Some(NullBuffer::new_null(N / 2)),
            );
            check(format!("{what} in fixed"), vec![Arc::new(pairs)], false);
            // Through a level without NULLs of its own.
            let plain = structs(None);
            let twice = StructArray::new(
                vec![item(plain.data_type())].into(),
                vec![Arc::clone(&plain)],
                none(),
            );
            check(format!("{what} in structs"), vec![Arc::new(twice)], false);
            let views = ListViewArray::new(
                Arc::clone(&field),
                vec![0; N].into(),
                vec![N as i32; N].into(),
                Arc::clone(&column),
                none(),
            );
            check(format!("{what} in views"), vec![Arc::new(views)], false);
            // Every row of the union names its other child.
            let union = UnionArray::try_new(
                UnionFields::try_new(
                    [0, 1],
                    [
                        field.as_ref().clone(),
                        Field::new("n", DataType::Int64, true),
                    ],
                )
                .expect("fields"),
                ScalarBuffer::from(vec![1_i8; N]),
                None,
                vec![Arc::clone(&column), numbers.slice(0, N)],
            );
            let union = Arc::new(union.expect("union"));
            check(format!("{what} in union"), vec![union], false);
            // Two ordered dictionaries of structs that differ in a number
            // and hold a NULL over the values.
            let hidden = columns(&none).into_iter().find(|(name, _)| *name == what);
            let hidden = hidden.expect("the column").1;
            let dictionary = |first: usize| -> ArrayRef {
                let values = StructArray::from(vec![
                    (Arc::clone(&field), Arc::clone(&hidden)),
                    (item(&DataType::Int64), numbers.slice(first, N)),
                ]);
                let keys = Int32Array::from_iter_values(0..N as i32);
                let values = Arc::new(values);
                Arc::new(DictionaryArray::<Int32Type>::try_new(keys, values).expect("keys"))
            };
            let both = vec![dictionary(0), dictionary(N / 2)];
            check(format!("{what} in dictionaries"), both, true);
        }
    }

    /// Values that several rows show are copied once for all of them, so
    /// the copy is no larger than the input: rows that each show 100 KB of
    /// one buffer, all of it or all but an end.
    #[test]
    fn values_that_rows_share_are_copied_once() {
        use datafusion::arrow::array::{make_view, ListViewArray, StringViewArray, UInt8Array};
        use datafusion::arrow::buffer::Buffer;
        const LONG: usize = 100 << 10;
        const N: usize = 64;
        let bytes: Vec<u8> = (0..LONG).map(|i| b'a' + (i % 23) as u8).collect();
        let spans = || (0..N).map(|i| (i * 31 % N, LONG - N - i));
        let views = spans().map(|(start, len)| make_view(&bytes[start..][..len], 0, start as u32));
        let columns: [ArrayRef; 2] = [
            Arc::new(StringViewArray::new(
                views.collect(),
                vec![Buffer::from(bytes.as_slice())],
                None,
            )),
            Arc::new(ListViewArray::new(
                Arc::new(Field::new_list_field(DataType::UInt8, true)),
                spans().map(|(start, _)| start as i32).collect(),
                spans().map(|(_, len)| len as i32).collect(),
                Arc::new(UInt8Array::from(bytes.clone())),
                None,
            )),
        ];
        for column in columns {
            let (peak, copy) = counting::peak_since(|| compact_one(&column).expect("compact"));
            assert_eq!(copy.to_data(), column.to_data());
            assert!(peak < LONG + (16 << 10), "{peak} bytes at the peak");
        }
    }

    /// Chunks of one row, each with another value, whose ordered
    /// dictionaries hold values of the others: each chunk kept a copy of all
    /// the used values in its dictionary, quadratic in the rows (R5-F1).
    /// Twice the rows take about twice the space, in the result and at the
    /// peak, and the rows and their ranking stay as they were:
    ///
    /// - `opposite`: two dictionaries in turn, one the reverse of the other
    ///   (the review's);
    /// - `rotated`: a dictionary for each chunk, no two in one order, all of
    ///   them slices of one array;
    /// - `full`: a dictionary for each chunk, all in one order, whose used
    ///   values together do not fit the `Int8` keys;
    /// - `parts`: a dictionary for each chunk, an eighth of the values in one
    ///   order, which share one dictionary. No list of what each holds is
    ///   kept to find that order.
    #[test]
    fn ordered_dictionaries_take_space_for_the_rows_kept_not_for_each_other() {
        use datafusion::arrow::array::{DictionaryArray, Int32Array, Int8Array};
        use datafusion::arrow::datatypes::{Int32Type, Int64Type, Int8Type};
        // `key` of a one-row chunk with `values`.
        let chunk = |key: usize, values: ArrayRef, small: bool| -> ArrayRef {
            if small {
                let key = Int8Array::from(vec![key as i8]);
                Arc::new(DictionaryArray::<Int8Type>::try_new(key, values).expect("dictionary"))
            } else {
                let key = Int32Array::from(vec![key as i32]);
                Arc::new(DictionaryArray::<Int32Type>::try_new(key, values).expect("dictionary"))
            }
        };
        let ints = |values: Vec<i64>| Arc::new(Int64Array::from(values)) as ArrayRef;
        let chunks = |name: &str, n: usize| -> Vec<ArrayRef> {
            let last = n as i64;
            let up = ints((0..last).collect());
            let down = ints((0..last).rev().collect());
            let twice = ints((0..last).chain(0..last).collect());
            let long = ints((0..last + 128).collect());
            (0..n)
                .map(|row| match name {
                    "opposite" if row % 2 == 0 => chunk(row, Arc::clone(&up), false),
                    "opposite" => chunk(n - 1 - row, Arc::clone(&down), false),
                    "rotated" => chunk(n / 2, twice.slice(row, n), false),
                    "full" => chunk(64, long.slice(row, 128), true),
                    _ => {
                        let held = |v: &usize| {
                            *v == row
                                || ((v * v * 31 + row * row * 17 + v * row) % 1009)
                                    .is_multiple_of(8)
                        };
                        let part: Vec<i64> = (0..n).filter(held).map(|v| v as i64).collect();
                        let key = part.iter().position(|v| *v == row as i64).expect("held");
                        chunk(key, ints(part), false)
                    }
                })
                .collect()
        };
        let values = |column: &ArrayRef| -> Vec<i64> {
            let values = Arc::clone(inner(column).as_any_dictionary().values());
            values.as_primitive::<Int64Type>().values().to_vec()
        };
        let joined = |dictionaries: &[Vec<i64>], used: &HashSet<i64>| -> Vec<i64> {
            let mut met = HashSet::new();
            let all = dictionaries.iter().flatten().copied();
            all.filter(|v| used.contains(v) && met.insert(*v)).collect()
        };
        for name in ["opposite", "rotated", "full", "parts"] {
            for level in 0..3 {
                let mut before = None;
                for n in [512, 1024] {
                    let what = format!("{name} {level} {n}");
                    let columns: Vec<ArrayRef> = chunks(name, n)
                        .iter()
                        .map(|array| Arc::clone(&nest(array, true)[level]))
                        .collect();
                    let given = columns.clone();
                    let (peak, compacted) =
                        counting::peak_since(|| compact(given, true).expect("compact"));
                    let mut buffers = Vec::new();
                    for column in &compacted {
                        allocations(&column.to_data(), &mut buffers);
                    }
                    let buffers: HashSet<(usize, usize)> = buffers.into_iter().collect();
                    let result: usize = buffers.iter().map(|(_, len)| len).sum();

                    let old: Vec<Vec<i64>> = columns.iter().map(values).collect();
                    let new: Vec<Vec<i64>> = compacted.iter().map(values).collect();
                    let mut used = HashSet::new();
                    for (i, (column, kept)) in compacted.iter().zip(&columns).enumerate() {
                        let row = |column: &ArrayRef, values: &[i64]| {
                            values[used_keys(&inner(column))[0].expect("a key")]
                        };
                        let value = row(kept, &old[i]);
                        assert_eq!(row(column, &new[i]), value, "{what}: row {i}");
                        used.insert(value);
                    }
                    assert_eq!(used.len(), n, "{what}");
                    if name == "parts" {
                        // One order for all, and each chunk's own in it.
                        assert!(new.iter().all(|kept| *kept == new[0]), "{what}");
                        assert_eq!(new[0].len(), n, "{what}");
                        for old in &old {
                            let mut rest = new[0].iter();
                            assert!(old.iter().all(|v| rest.any(|w| w == v)), "{what}");
                        }
                    } else {
                        for (old, new) in old.iter().zip(&new) {
                            let mut rest = old.iter();
                            assert!(new.iter().all(|v| rest.any(|w| w == v)), "{what}");
                        }
                        assert_eq!(joined(&new, &used), joined(&old, &used), "{what}");
                    }
                    if name == "opposite" {
                        // Few enough that each keeps every used value.
                        let kept: HashSet<&Vec<i64>> = new.iter().collect();
                        assert_eq!(kept.len(), 2, "{what}");
                        assert!(new.iter().all(|kept| kept.len() == n), "{what}");
                    }

                    // One copy of the values a chunk is 8 KB a row at 1024.
                    assert!(result < 64 * n, "{what}: {result} bytes");
                    if let Some((half_result, half_peak)) = before {
                        assert!(result < half_result * 5 / 2, "{what}: {result} bytes");
                        assert!(peak < half_peak * 5 / 2, "{what}: {peak} at the peak");
                    }
                    before = Some((result, peak));
                }
            }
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
