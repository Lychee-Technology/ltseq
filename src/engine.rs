//! DataFusion engine configuration and session management
//!
//! This module provides:
//! - Global Tokio runtime for async operations
//! - Configured SessionContext factory for optimal performance
//! - ltseq's optimizer rules (`FloatListZeros`, #245;
//!   `KeepSortsAboveOffsets`, #339; `DropFloatStatistics`, #291)
//! - Test-only overrides of the session layout (`LayoutOverrides`)

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::execution::config::SessionConfig;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner};
use datafusion::prelude::SessionContext;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use tokio::runtime::Runtime;

use crate::float_statistics::DropFloatStatistics;
use crate::ops::lookup::OneRowPerKeyPlanner;
use crate::ops::tail::KeepOrderedDictionaries;
use crate::rewrite_guard::{
    self, Guarded, GuardedPhysical, KeepDemandedKeys, KeepStableSorts, NoZeroFetchSorts,
};
use crate::source::LocalFiles;
use crate::transpiler::FloatListZeros;

/// Default batch size for DataFusion operations.
/// 16384 rows reduces per-batch overhead for large scans while
/// maintaining reasonable memory usage per batch.
pub(crate) const DEFAULT_BATCH_SIZE: usize = 16384;

// Global Tokio runtime for async operations, one worker per available CPU
pub static RUNTIME: LazyLock<Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(*NUM_CPUS)
        .thread_stack_size(crate::stack::WORKER_STACK)
        .enable_all()
        .build()
        .expect("Failed to create Tokio runtime")
});

/// Number of CPU cores available (cached for performance)
pub static NUM_CPUS: LazyLock<usize> = LazyLock::new(|| {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
});

// The process-wide overrides; zero means "not overridden".
static TARGET_PARTITIONS_OVERRIDE: AtomicUsize = AtomicUsize::new(0);
static BATCH_SIZE_OVERRIDE: AtomicUsize = AtomicUsize::new(0);

/// Test-only overrides of a session's parallelism and batch size (#274).
///
/// The default parallelism is the CPU count, so a result that depends on
/// the partition count passes on a small machine and fails on a large one.
/// Tests and measurements (#251) pin both values to run the same check at
/// every layout. The overrides are process-wide and read when a session is
/// created: a table keeps the layout in effect at its reader or constructor
/// call through every later transform and execution. Python sets them
/// through `ltseq._testing`; they are not public API.
///
/// Each session carries the overrides it was created with as a config
/// extension, so evaluators that bypass DataFusion (`parallel_scan`) follow
/// the same layout as the session they run for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct LayoutOverrides {
    pub(crate) target_partitions: Option<NonZeroUsize>,
    pub(crate) batch_size: Option<NonZeroUsize>,
}

impl LayoutOverrides {
    /// The overrides a session created now would use.
    fn current() -> Self {
        LayoutOverrides {
            target_partitions: NonZeroUsize::new(
                TARGET_PARTITIONS_OVERRIDE.load(Ordering::Relaxed),
            ),
            batch_size: NonZeroUsize::new(BATCH_SIZE_OVERRIDE.load(Ordering::Relaxed)),
        }
    }

    /// Make these the process-wide overrides and return the previous ones.
    fn install(self) -> Self {
        let swap = |slot: &AtomicUsize, value: Option<NonZeroUsize>| {
            NonZeroUsize::new(slot.swap(value.map_or(0, NonZeroUsize::get), Ordering::Relaxed))
        };
        LayoutOverrides {
            target_partitions: swap(&TARGET_PARTITIONS_OVERRIDE, self.target_partitions),
            batch_size: swap(&BATCH_SIZE_OVERRIDE, self.batch_size),
        }
    }

    /// The overrides `session` was created with; none for a session built
    /// outside `create_session_context`.
    pub(crate) fn of(session: &SessionContext) -> Self {
        session
            .copied_config()
            .get_extension::<LayoutOverrides>()
            .map_or_else(LayoutOverrides::default, |overrides| *overrides)
    }

    /// The `(target_partitions, batch_size)` a session with these overrides
    /// is configured with, as `_engine_config` reports it, if any part of
    /// the layout is pinned; a part left unpinned is the engine default.
    /// `None` if nothing is pinned. An evaluator that bypasses DataFusion
    /// runs at this layout, so a pinned test gets the same layout on both
    /// paths, and keeps its own tuning when there is none.
    pub(crate) fn pinned(self) -> Option<(usize, usize)> {
        (self != LayoutOverrides::default()).then(|| (self.target_partitions(), self.batch_size()))
    }

    fn target_partitions(self) -> usize {
        self.target_partitions.map_or(*NUM_CPUS, NonZeroUsize::get)
    }

    fn batch_size(self) -> usize {
        self.batch_size
            .map_or(DEFAULT_BATCH_SIZE, NonZeroUsize::get)
    }
}

/// Create a new SessionContext with optimized configuration.
///
/// Configuration choices:
/// - `target_partitions`: Set to number of CPUs for parallel execution
/// - `batch_size`: 16384 rows (reduces per-batch overhead for large scans)
/// - `information_schema`: Disabled (not needed, saves memory)
/// - `repartition_joins`: Enabled for parallel join execution
/// - `repartition_aggregations`: Enabled for parallel aggregations
/// - `enable_aggregate_dynamic_filter_pushdown`: Disabled, so a scan keeps
///   the values a float `min` or `max` needs (#253)
/// - `unions_to_filter`, `WindowTopN`, `filter_null_join_keys` and
///   `HashJoinBuffering`: Off, as DataFusion 55 ships them, but set here,
///   so that no rule the rewrite table has not rated runs (#273)
/// - `KeepDemandedKeys`: First optimizer rule, so a filter does not skip
///   the keys a sort, grouping, `distinct` or join demands (X4, #273)
/// - The rules the rule inventory rates Restricted run behind their guards
///   (`rewrite_guard::Guarded`, `GuardedPhysical`; #273). For order (X5),
///   `join_selection` keeps each join's inputs and `OptimizeAggregateOrder`
///   does not run
/// - `KeepStableSorts`: Before DataFusion's physical rules, so
///   `EnsureRequirements` keeps the full order of every stable sort (X5,
///   #273)
/// - `FloatListZeros`: Last optimizer rule, so a float IN list compares
///   -0.0 equal to 0.0 however DataFusion built it (#245)
/// - `NoZeroFetchSorts`: After DataFusion's physical optimizer rules, so a
///   sort kept under `head(0)` for a key that can fail reads its whole input
///   instead of planning a TopK of no rows, which panics (#273)
/// - `KeepOrderedDictionaries`: Last physical optimizer rule, so a tail's
///   dictionaries stay as it returns them through the operators above (#582)
/// - `DropFloatStatistics`: First physical optimizer rule, so no Parquet
///   scan skips or replaces float values by statistics that leave NaN out
///   or by bloom filters that tell the zeros apart (#291)
/// - `KeepSortsAboveOffsets`: Next, so a sort required above a slice is not
///   planned beneath its offset (#339)
/// - `LocalFiles`: The store of local files, so an execution that looks up
///   a file a reader listed fails if the file has disappeared (#262), and
///   reads its Parquet footer afresh (#359)
/// - `QueryPlanner`: DataFusion's planner plus those of LTSeq's own plan
///   nodes, such as the check under a lookup's join (#351)
///
/// `LayoutOverrides` replaces the first two when a test has set them.
pub fn create_session_context() -> Arc<SessionContext> {
    session_context_with(LayoutOverrides::current())
}

/// A session with the given overrides; Rust tests use it to pin a layout
/// without touching the process-wide values other test threads read.
pub(crate) fn session_context_with(overrides: LayoutOverrides) -> Arc<SessionContext> {
    let mut config = SessionConfig::new()
        .with_target_partitions(overrides.target_partitions())
        .with_batch_size(overrides.batch_size())
        .with_information_schema(false)
        .with_repartition_joins(true)
        .with_repartition_aggregations(true)
        .with_coalesce_batches(true)
        .with_extension(Arc::new(overrides));

    // Enable Parquet filter pushdown for predicate skipping
    config.options_mut().execution.parquet.pushdown_filters = true;
    config.options_mut().execution.parquet.reorder_filters = true;
    // DataFusion 55 tells an ungrouped `min` or `max` by its name and pushes
    // `x < min so far` or `x > max so far` into the scan, which compares
    // floats in DataFusion's order. That drops values the contract's order
    // needs (`transpiler::min_max`): a NaN with the sign bit set is below
    // `2.0` there, so `max` lost it, and `min` lost `0.0` once it had seen
    // `-0.0`. The filter is chosen by name alone, so it is off for every type.
    config
        .options_mut()
        .optimizer
        .enable_aggregate_dynamic_filter_pushdown = false;
    keep_unrated_rules_off(&mut config);

    let session = new_session(config);
    let state = session.state();
    // `KeepDemandedKeys` runs first in every pass, before `push_down_filter`
    // (X4, #273). The rules
    // the rule inventory rates Restricted run behind their guards
    // (`rewrite_guard`). `FloatListZeros` is appended, so it runs after the
    // rules that build IN lists in every pass.
    let logical = std::iter::once(Arc::new(KeepDemandedKeys) as _)
        .chain(state.optimizers().iter().map(|rule| {
            match rewrite_guard::logical_guard(rule.name()) {
                Some(guard) => Arc::new(Guarded::new(Arc::clone(rule), guard)) as _,
                None => Arc::clone(rule),
            }
        }))
        .chain(std::iter::once(Arc::new(FloatListZeros) as _))
        .collect();
    // `DropFloatStatistics` goes before DataFusion's physical rules, so the
    // ones that read a scan's statistics see what the scan reads, and
    // `KeepSortsAboveOffsets` too, so `EnsureRequirements` sees its limits;
    // and `NoZeroFetchSorts` after every rule that gives a sort a fetch.
    // `KeepOrderedDictionaries` is last, as it changes the projections and
    // repartitions those rules leave. (`KeepFileOrder`, #325, went with
    // DataFusion 56: a scan with a declared output ordering always reads its
    // files in order there, apache/datafusion#26434.)
    let rules = [
        Arc::new(DropFloatStatistics) as _,
        Arc::new(KeepSortsAboveOffsets) as _,
        Arc::new(KeepStableSorts) as _,
    ]
    .into_iter()
    .chain(state.physical_optimizers().iter().map(|rule| {
        if let Some(guard) = rewrite_guard::physical_guard(rule.name()) {
            Arc::new(GuardedPhysical::new(Arc::clone(rule), guard)) as _
        } else {
            Arc::clone(rule)
        }
    }))
    .chain([
        Arc::new(NoZeroFetchSorts) as _,
        Arc::new(KeepOrderedDictionaries) as _,
    ])
    .collect();
    let state = SessionStateBuilder::new_from_existing(state)
        .with_optimizer_rules(logical)
        .with_physical_optimizer_rules(rules)
        .with_query_planner(Arc::new(QueryPlanner))
        .build();
    let session = SessionContext::new_with_state(state);
    let footers = session
        .runtime_env()
        .cache_manager
        .get_file_metadata_cache();
    session.register_object_store(
        ObjectStoreUrl::local_filesystem().as_ref(),
        Arc::new(LocalFiles::new(footers)),
    );
    Arc::new(session)
}

/// Turns off, by their flags, the rules the rewrite table rates Disabled
/// (#273): `unions_to_filter`, `WindowTopN`, `filter_null_join_keys` and
/// `HashJoinBuffering`.
///
/// DataFusion 55 ships each of them off, and none of them has been rated
/// for row-wise demand or the defined order. One is known to break §20.2:
/// `unions_to_filter` merges the filters of `UNION DISTINCT` branches over
/// one source into `p OR q`, which suppresses `p`'s errors where `q` is
/// TRUE, while each branch demanded its own predicate on every row.
///
/// Setting them here, rather than relying on the defaults, keeps them off
/// through an upgrade that turns one on by default; turning one on is a
/// change of its rating in the inventory.
fn keep_unrated_rules_off(config: &mut SessionConfig) {
    let options = config.options_mut();
    options.optimizer.enable_unions_to_filter = false;
    options.optimizer.enable_window_topn = false;
    options.optimizer.filter_null_join_keys = false;
    options.execution.hash_join_buffering_capacity = 0;
}

/// DataFusion's planner, plus the planners of the plan nodes LTSeq adds.
#[derive(Debug)]
struct QueryPlanner;

#[async_trait]
impl datafusion::execution::context::QueryPlanner for QueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session: &dyn Session,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let planners: Vec<Arc<dyn ExtensionPlanner + Send + Sync>> = vec![
            Arc::new(OneRowPerKeyPlanner),
            // The barrier of `KeepDemandedKeys` (X4, #273).
            Arc::new(rewrite_guard::DemandBarrierPlanner),
        ];
        DefaultPhysicalPlanner::with_extension_planners(planners)
            .create_physical_plan(logical_plan, session)
            .await
    }
}

/// Puts a limit with the same fetch and no offset over every limit that
/// skips rows and has a fetch, so that an order required above the offset
/// is sorted above it (#339).
///
/// DataFusion 55's `EnsureRequirements` pushes an order requirement down
/// through a `GlobalLimitExec` with a fetch, and gives the operator below it
/// the limit's fetch without its offset. `sort("a").tail(5).sort("a", "b")`,
/// when `tail` was a slice (before #582), then kept the first 5 rows by
/// `(a, b)` beneath the limit, which skipped all of them; above a slice of a table with no declared order, any sort
/// did the same. A window's sort and the kernels' own sorts after a slice
/// lost rows the same way. `EnsureRequirements` does not push a
/// requirement that carries a fetch through an operator that drops rows, so
/// under the outer limit the requirement stops at the offset limit and is
/// sorted above it. The outer limit passes on every row the inner one
/// returns, and `LimitPushdown` folds it into what is above.
///
/// Remove it with the DataFusion upgrade that stops pushing a requirement
/// through such a limit, once #339's tests pass without it.
#[derive(Debug)]
struct KeepSortsAboveOffsets;

impl PhysicalOptimizerRule for KeepSortsAboveOffsets {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let fetch = node
                .downcast_ref::<GlobalLimitExec>()
                .filter(|limit| limit.skip() > 0)
                .and_then(GlobalLimitExec::fetch);
            Ok(match fetch {
                Some(fetch) => {
                    Transformed::yes(Arc::new(GlobalLimitExec::new(node, 0, Some(fetch))) as _)
                }
                None => Transformed::no(node),
            })
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "ltseq_keep_sorts_above_offsets"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn new_session(config: SessionConfig) -> SessionContext {
    SessionContext::new_with_config(config)
}

/// Set the layout overrides (`None` clears one) and return the previous
/// pair. Tests restore the previous pair when they finish.
#[pyfunction]
#[pyo3(signature = (target_partitions=None, batch_size=None))]
pub(crate) fn _set_layout_overrides(
    target_partitions: Option<isize>,
    batch_size: Option<isize>,
) -> PyResult<(Option<usize>, Option<usize>)> {
    // Signed, so that a negative value gets the same `ValueError` as zero
    // instead of the `OverflowError` of PyO3's conversion to `usize`.
    let positive = |name: &str, value: Option<isize>| match value {
        None => Ok(None),
        Some(n) => usize::try_from(n)
            .ok()
            .and_then(NonZeroUsize::new)
            .map(Some)
            .ok_or_else(|| PyValueError::new_err(format!("{name} must be at least 1, got {n}"))),
    };
    let previous = LayoutOverrides {
        target_partitions: positive("target_partitions", target_partitions)?,
        batch_size: positive("batch_size", batch_size)?,
    }
    .install();
    Ok((
        previous.target_partitions.map(NonZeroUsize::get),
        previous.batch_size.map(NonZeroUsize::get),
    ))
}

/// The layout a session created now would use (`target_partitions`,
/// `batch_size`) and the defaults the overrides replace
/// (`default_target_partitions`, `default_batch_size`).
#[pyfunction]
pub(crate) fn _engine_config() -> HashMap<&'static str, usize> {
    let current = LayoutOverrides::current();
    let defaults = LayoutOverrides::default();
    HashMap::from([
        ("target_partitions", current.target_partitions()),
        ("batch_size", current.batch_size()),
        ("default_target_partitions", defaults.target_partitions()),
        ("default_batch_size", defaults.batch_size()),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::dataframe::DataFrame;
    use datafusion::logical_expr::Expr;

    // These tests build sessions from explicit overrides instead of
    // installing them: the process-wide values are shared by every test
    // thread, and installing them here would change other tests' sessions.

    #[test]
    fn overrides_set_the_session_layout_and_travel_with_it() {
        let overrides = LayoutOverrides {
            target_partitions: NonZeroUsize::new(3),
            batch_size: NonZeroUsize::new(7),
        };
        let session = session_context_with(overrides);
        let options = session.copied_config();
        assert_eq!(options.target_partitions(), 3);
        assert_eq!(options.batch_size(), 7);
        assert_eq!(LayoutOverrides::of(&session), overrides);
        assert_eq!(overrides.pinned(), Some((3, 7)));
    }

    #[test]
    fn a_part_left_unpinned_is_the_engine_default() {
        let overrides = LayoutOverrides {
            target_partitions: NonZeroUsize::new(2),
            batch_size: None,
        };
        assert_eq!(overrides.pinned(), Some((2, DEFAULT_BATCH_SIZE)));
        assert_eq!(LayoutOverrides::default().pinned(), None);
    }

    #[test]
    fn without_overrides_the_session_keeps_the_defaults() {
        let session = session_context_with(LayoutOverrides::default());
        let options = session.copied_config();
        assert_eq!(options.target_partitions(), *NUM_CPUS);
        assert_eq!(options.batch_size(), DEFAULT_BATCH_SIZE);
        assert_eq!(LayoutOverrides::of(&session), LayoutOverrides::default());
    }

    #[test]
    fn the_rules_rated_disabled_stay_off() {
        let session = session_context_with(LayoutOverrides::default());
        let options = session.copied_config();
        let options = options.options();
        assert!(!options.optimizer.enable_unions_to_filter);
        assert!(!options.optimizer.enable_window_topn);
        assert!(!options.optimizer.filter_null_join_keys);
        assert_eq!(options.execution.hash_join_buffering_capacity, 0);
        assert!(!options.optimizer.enable_aggregate_dynamic_filter_pushdown);
    }

    #[test]
    fn a_session_built_elsewhere_has_no_overrides() {
        assert_eq!(
            LayoutOverrides::of(&SessionContext::new()),
            LayoutOverrides::default()
        );
    }

    // The IN-list regressions below build their plans through the native
    // DataFrame API rather than the SQL planner: the Rust core keeps no SQL
    // path, its tests included (#348).

    async fn physical_plan_text(df: &DataFrame) -> String {
        let plan = df
            .clone()
            .create_physical_plan()
            .await
            .expect("physical plan");
        let text = datafusion::physical_plan::displayable(plan.as_ref())
            .indent(true)
            .to_string();
        text
    }

    fn plan_line<'a>(plan: &'a str, prefix: &str) -> &'a str {
        plan.lines()
            .find(|line| line.contains(prefix))
            .unwrap_or_else(|| panic!("missing `{prefix}` in plan:\n{plan}"))
    }

    fn register_t1(session: &SessionContext) {
        use datafusion::arrow::array::{Int32Array, RecordBatch};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::MemTable;

        let schema = Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int32, true),
            Field::new("d", DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![2, 10, 5, 7])),
                Arc::new(Int32Array::from(vec![0, 2, 2, 1])),
            ],
        )
        .expect("valid t batch");
        let table = MemTable::try_new(schema, vec![vec![batch]]).expect("t MemTable");
        session
            .register_table("t", Arc::new(table))
            .expect("register t");
    }

    fn register_t2(session: &SessionContext) {
        use datafusion::arrow::array::{Int64Array, RecordBatch};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::MemTable;

        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("x", DataType::Int64, true),
            Field::new("y", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![0, 1, 2, 3])),
                Arc::new(Int64Array::from(vec![Some(1), Some(5), Some(9), None])),
                Arc::new(Int64Array::from(vec![Some(0), Some(5), None, Some(0)])),
            ],
        )
        .expect("valid t2 batch");
        let table = MemTable::try_new(schema, vec![vec![batch]]).expect("t2 MemTable");
        session
            .register_table("t2", Arc::new(table))
            .expect("register t2");
    }

    /// `n IN (2, 100, 101, CASE WHEN d > 5 THEN 1 ELSE d END * 5)`
    fn t1_in_list() -> Expr {
        use datafusion::prelude::{col, lit, when};
        let case = when(col("d").gt(lit(5i32)), lit(1i32))
            .otherwise(col("d"))
            .expect("CASE expression");
        col("n").in_list(
            vec![lit(2i32), lit(100i32), lit(101i32), case * lit(5i32)],
            false,
        )
    }

    /// `x IN (CASE WHEN y = 0 THEN 1 ELSE y END, 20, 21, 22)`
    fn t2_in_list() -> Expr {
        use datafusion::prelude::{col, lit, when};
        let case = when(col("y").eq(lit(0i64)), lit(1i64))
            .otherwise(col("y"))
            .expect("CASE expression");
        col("x").in_list(vec![case, lit(20i64), lit(21i64), lit(22i64)], false)
    }

    #[test]
    fn dynamic_case_in_list_projection_and_filter_t1() {
        use datafusion::arrow::array::{Array, BooleanArray, Int32Array};
        use datafusion::prelude::col;

        let session = session_context_with(LayoutOverrides::default());
        register_t1(&session);
        RUNTIME.block_on(async {
            let table = session.table("t").await.expect("table t");

            let proj = table
                .clone()
                .select(vec![col("n"), t1_in_list().alias("result")])
                .expect("projection")
                .sort(vec![col("n").sort(true, false)])
                .expect("sort projection");
            let proj_plan = physical_plan_text(&proj).await;
            let proj_line = plan_line(&proj_plan, "ProjectionExec:");
            assert!(
                proj_line.contains("IN ([") && proj_line.contains("CASE WHEN"),
                "expected dynamic IN list in projection plan:\n{proj_plan}"
            );
            assert!(
                !proj_line.contains("IN (SET)"),
                "unexpected static IN (SET) in projection plan:\n{proj_plan}"
            );

            let batches = proj.collect().await.expect("proj collect");
            let mut got_proj = Vec::new();
            for batch in batches {
                let n = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("n Int32Array");
                let res = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .expect("result BooleanArray");
                for row in 0..batch.num_rows() {
                    got_proj.push((n.value(row), (!res.is_null(row)).then(|| res.value(row))));
                }
            }
            assert_eq!(
                got_proj,
                vec![
                    (2, Some(true)),
                    (5, Some(false)),
                    (7, Some(false)),
                    (10, Some(true)),
                ]
            );

            let filtered = table
                .filter(t1_in_list())
                .expect("filter")
                .select(vec![col("n")])
                .expect("filter projection")
                .sort(vec![col("n").sort(true, false)])
                .expect("sort filter");
            let filter_plan = physical_plan_text(&filtered).await;
            let filter_line = plan_line(&filter_plan, "FilterExec:");
            assert!(
                filter_line.contains("IN ([") && filter_line.contains("CASE WHEN"),
                "expected dynamic IN list in filter plan:\n{filter_plan}"
            );
            assert!(
                !filter_line.contains("IN (SET)"),
                "unexpected static IN (SET) in filter plan:\n{filter_plan}"
            );

            let batches = filtered.collect().await.expect("filter collect");
            let kept: Vec<i32> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .expect("n Int32Array")
                        .values()
                        .iter()
                        .copied()
                })
                .collect();
            assert_eq!(kept, vec![2, 10]);
        });
    }

    #[test]
    fn dynamic_case_in_list_null_semantics_t2() {
        use datafusion::arrow::array::{Array, BooleanArray, Int64Array};
        use datafusion::prelude::col;

        let session = session_context_with(LayoutOverrides::default());
        register_t2(&session);
        RUNTIME.block_on(async {
            let table = session.table("t2").await.expect("table t2");

            let proj = table
                .clone()
                .select(vec![col("k"), t2_in_list().alias("result")])
                .expect("t2 projection")
                .sort(vec![col("k").sort(true, false)])
                .expect("sort t2 projection");
            let proj_plan = physical_plan_text(&proj).await;
            let proj_line = plan_line(&proj_plan, "ProjectionExec:");
            assert!(
                proj_line.contains("IN ([") && proj_line.contains("CASE WHEN"),
                "expected dynamic IN list in T2 projection plan:\n{proj_plan}"
            );
            assert!(
                !proj_line.contains("IN (SET)"),
                "unexpected static IN (SET) in T2 projection plan:\n{proj_plan}"
            );

            let batches = proj.collect().await.expect("t2 proj collect");
            let mut got = Vec::new();
            for batch in batches {
                let res = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .expect("result BooleanArray");
                for row in 0..batch.num_rows() {
                    got.push((!res.is_null(row)).then(|| res.value(row)));
                }
            }
            assert_eq!(got, vec![Some(true), Some(true), None, None]);

            let filtered = table
                .filter(t2_in_list())
                .expect("t2 filter")
                .select(vec![col("k")])
                .expect("t2 filter projection")
                .sort(vec![col("k").sort(true, false)])
                .expect("sort t2 filter");
            let filter_plan = physical_plan_text(&filtered).await;
            let filter_line = plan_line(&filter_plan, "FilterExec:");
            assert!(
                filter_line.contains("IN ([") && filter_line.contains("CASE WHEN"),
                "expected dynamic IN list in T2 filter plan:\n{filter_plan}"
            );
            assert!(
                !filter_line.contains("IN (SET)"),
                "unexpected static IN (SET) in T2 filter plan:\n{filter_plan}"
            );

            let batches = filtered.collect().await.expect("t2 filter collect");
            let kept: Vec<i64> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("k Int64Array")
                        .values()
                        .iter()
                        .copied()
                })
                .collect();
            assert_eq!(kept, vec![0, 1]);
        });
    }

    #[test]
    fn literal_only_in_list_retains_static_filter() {
        use datafusion::prelude::{col, lit};

        let session = session_context_with(LayoutOverrides::default());
        register_t2(&session);
        RUNTIME.block_on(async {
            let filtered = session
                .table("t2")
                .await
                .expect("table t2")
                .filter(col("x").in_list(vec![lit(1i64), lit(2i64), lit(3i64), lit(4i64)], false))
                .expect("filter")
                .select(vec![col("k")])
                .expect("projection");
            let plan = physical_plan_text(&filtered).await;
            let filter_line = plan_line(&plan, "FilterExec:");
            assert!(
                filter_line.contains("IN (SET)"),
                "expected literal-only IN list to keep IN (SET):\n{plan}"
            );
        });
    }
}
