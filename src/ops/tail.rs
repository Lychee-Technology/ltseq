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
//! batches: a slice of an Arrow array keeps the whole array's buffers, and
//! the input's batches can be slices of something much larger (a sort's
//! output, an in-memory table), which a small tail would otherwise keep
//! alive for as long as its result lives.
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

use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::compute::BatchCoalescer;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Column, Result};
use datafusion::dataframe::DataFrame;
use datafusion::datasource::TableType;
use datafusion::execution::session_state::SessionState;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, LogicalPlan, SortExpr, TableProviderFilterPushDown};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    displayable, execute_stream_partitioned, DisplayAs, DisplayFormatType, ExecutionPlan,
    ExecutionPlanProperties, Partitioning, PlanProperties, ReplaceChildrenOptions,
};
use futures_util::{stream, StreamExt, TryStreamExt};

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
    let (state, plan) = crate::ops::sort::in_table_order(table)?.into_parts();
    let source = TailSource {
        schema: Arc::clone(plan.schema().inner()),
        state,
        plan,
        n,
        order: sort_specs_to_df_sort_exprs(&table.sort_specs),
    };
    let df = table
        .session
        .read_table(Arc::new(source))
        .map_err(|e| LtseqError::with_context("Failed to plan tail()", e))?;
    // The rows keep their columns and their order, so the declared order
    // still describes them. The scan returns them in that order, which
    // `ordered_df` sees through `scan_order` and so adds no sort.
    Ok(LTSeqTable::from_df_with_schema(
        Arc::clone(&table.session),
        df,
        Arc::clone(table.require_schema()?),
        table.sort_specs.clone(),
        None,
    ))
}

/// The declared order a tail's scan returns its rows in, when `plan` is
/// such a scan: `sort::ends_in_order` reads it, so a table read after a
/// tail is not sorted again.
pub(crate) fn scan_order(plan: &LogicalPlan) -> Option<Vec<SortExpr>> {
    let LogicalPlan::TableScan(scan) = plan else {
        return None;
    };
    // A scan the optimizer has narrowed may have dropped a key's column.
    if scan.projection.is_some() {
        return None;
    }
    let source = datafusion::datasource::source_as_provider(&scan.source).ok()?;
    let tail = source.downcast_ref::<TailSource>()?;
    Some(tail.order.clone())
}

/// The last `n` rows of `plan`, a table's plan set to return its rows in
/// table order, which is `order` when the table declares one.
#[derive(Clone)]
struct TailSource {
    schema: SchemaRef,
    state: SessionState,
    plan: LogicalPlan,
    n: usize,
    order: Vec<SortExpr>,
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
        _session: &dyn Session,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let width = self.schema.fields().len();
        let indices: Vec<usize> = match projection {
            Some(indices) => indices.to_vec(),
            None => (0..width).collect(),
        };
        // A projection of no column still reads one, so that the batches
        // carry their row count through the plan beneath.
        let mut read = indices.clone();
        if read.is_empty() && width > 0 {
            read.push(0);
        }
        let df = DataFrame::new(self.state.clone(), self.plan.clone());
        let df = if read.len() == width && read.iter().copied().eq(0..width) {
            df
        } else {
            let columns = read
                .iter()
                .map(|&i| Expr::Column(Column::new_unqualified(self.schema.field(i).name())))
                .collect::<Vec<_>>();
            df.select(columns)?
        };
        let input = df.create_physical_plan().await?;
        let schema = Arc::new(self.schema.project(&indices)?);
        Ok(Arc::new(TailExec::new(input, schema, self.n)))
    }
}

/// The last `n` rows of `input`'s partitions read one after another, as one
/// partition, in `schema`: `input`'s columns, or none of them when `schema`
/// has no column.
///
/// `input` is planned and optimized on its own ([`TailSource`]) and is not
/// a child: the optimizer sees a leaf.
#[derive(Debug)]
pub(crate) struct TailExec {
    input: Arc<dyn ExecutionPlan>,
    schema: SchemaRef,
    n: usize,
    properties: Arc<PlanProperties>,
}

impl TailExec {
    fn new(input: Arc<dyn ExecutionPlan>, schema: SchemaRef, n: usize) -> Self {
        // The rows come in `input`'s order when it has one partition; read
        // one partition after another, they are in no order DataFusion can
        // state. Without columns there is no order to state.
        let in_order = input.output_partitioning().partition_count() == 1
            && schema.fields().len() == input.schema().fields().len();
        let equivalences = in_order
            .then(|| {
                input
                    .equivalence_properties()
                    .clone()
                    .with_new_schema(Arc::clone(&schema))
                    .ok()
            })
            .flatten()
            .unwrap_or_else(|| EquivalenceProperties::new(Arc::clone(&schema)));
        let properties = Arc::new(PlanProperties::new(
            equivalences,
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        TailExec {
            input,
            schema,
            n,
            properties,
        }
    }

    /// The input plan, for the pipeline diagnostics' walk of the plan.
    pub(crate) fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }
}

impl DisplayAs for TailExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "TailExec: n={}", self.n)?;
        // The input is not a child, so the plan's own display would not
        // show it: show it on one line.
        if matches!(t, DisplayFormatType::Default | DisplayFormatType::Verbose) {
            let input = displayable(self.input.as_ref()).indent(false).to_string();
            let nodes: Vec<&str> = input.lines().map(str::trim).collect();
            write!(f, ", input=[{}]", nodes.join(" <- "))?;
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
        let input = Arc::clone(&self.input);
        let schema = Arc::clone(&self.schema);
        let n = self.n;
        let batch_size = context.session_config().batch_size();
        let rows = stream::once(async move {
            // An operator with several inputs can return one partition per
            // input, in their order (`in_table_order`): read them in turn.
            let mut batches = stream::iter(execute_stream_partitioned(input, context)?).flatten();
            let mut suffix = Suffix::new(n);
            while let Some(batch) = batches.next().await {
                suffix.push(batch?)?;
            }
            Ok::<_, datafusion::error::DataFusionError>(stream::iter(
                suffix.finish(&schema, batch_size)?.into_iter().map(Ok),
            ))
        })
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
    /// into buffers of their own, with `schema`'s columns: those of the
    /// batches, or none.
    fn finish(mut self, schema: &SchemaRef, batch_size: usize) -> Result<Vec<RecordBatch>> {
        if let Some(front) = self.batches.front_mut() {
            let extra = self.rows.saturating_sub(self.n);
            *front = front.slice(extra, front.num_rows() - extra);
            self.rows -= extra;
        }
        if schema.fields().is_empty() {
            if self.rows == 0 {
                return Ok(Vec::new());
            }
            let options = RecordBatchOptions::new().with_row_count(Some(self.rows));
            return Ok(vec![RecordBatch::try_new_with_options(
                Arc::clone(schema),
                Vec::new(),
                &options,
            )?]);
        }
        let Some(first) = self.batches.front() else {
            return Ok(Vec::new());
        };
        // The coalescer reserves room for a whole batch: no more than the rows.
        let target = batch_size.min(self.rows).max(1);
        let mut coalescer = BatchCoalescer::new(first.schema(), target);
        for batch in self.batches {
            coalescer.push_batch(batch)?;
        }
        coalescer.finish_buffered_batch()?;
        let mut out = Vec::new();
        while let Some(batch) = coalescer.next_completed_batch() {
            out.push(batch);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{session_context_with, LayoutOverrides, RUNTIME};
    use crate::metadata::SortSpec;
    use datafusion::arrow::array::{Array, Int64Array};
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
            let out = suffix.finish(&schema, 4).expect("finish");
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
        let out = suffix.finish(&schema(), 8192).expect("finish");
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
}
