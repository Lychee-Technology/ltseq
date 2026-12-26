"""LinkedTable: a deferred, prefix-aliased equi-join created by SeqFrame.link()."""

from typing import TYPE_CHECKING, Callable

from .expr.transforms import _invoke_condition_lambda
from .helpers import _extract_join_keys

if TYPE_CHECKING:
    from .core import SeqFrame


class LinkedTable:
    """A deferred, prefix-aliased equi-join between a source and a target table.

    Created by :meth:`SeqFrame.link`. ``link()`` records the join condition and
    the target's alias but executes nothing; it computes the joined schema up
    front — target columns namespaced as ``{alias}_{col}``, source columns
    kept as-is — so column references resolve without a round trip.

    Every transform (``filter``/``select``/``derive``/``sort``/``slice``/
    ``distinct``) builds the lazy join plan and runs on top of it, returning a
    plain :class:`SeqFrame`. Because a transform applies AFTER the join, its
    row semantics follow the join: an inner/right/full join drops or adds
    unmatched rows, and a one-to-many match fans a source row out to several
    result rows — a following ``slice``/``filter`` sees the joined rows, not
    the original source rows. For the lazy joined table itself, call
    :meth:`derive` without arguments; :meth:`collect` executes it.

    ``link()`` itself returns a new ``LinkedTable`` layered on top of the
    current join plan, so multi-hop links compose: the second link's
    condition may reference the first link's ``{alias}_{col}`` columns, and
    its schema is computed from the real joined plan (not a stitched preview).

    This is a lazy equi-join, not a pointer/take structure: there is no cheap
    per-row navigation, only a DataFusion join that stays lazy until
    materialized.
    """

    def __init__(
        self,
        source_table: "SeqFrame",
        target_table: "SeqFrame",
        join_fn: Callable,
        alias: str,
        join_type: str = "inner",
    ):
        """
        Initialize a LinkedTable from source and target tables.

        Args:
            source_table: The primary table (e.g., orders). For a chained
                link this is the previous link's joined plan.
            target_table: The table being linked (e.g., products)
            join_fn: Lambda specifying the equi-join condition
            alias: Prefix applied to every target column (e.g., "prod")
            join_type: One of "inner", "left", "right", "full". Default: "inner"

        Raises:
            TypeError: If ``join_fn`` fails on the two schemas or tests a
                value against ``None`` with ``is`` / ``is not``. Checked here
                so that ``SeqFrame.link`` and a chained :meth:`link` both raise
                at the call.
        """
        try:
            _invoke_condition_lambda(join_fn, source_table._schema, target_table._schema)
        except Exception as e:
            raise TypeError(f"Invalid join condition: {e}")

        self._source = source_table
        self._target = target_table
        self._join_fn = join_fn
        self._alias = alias
        self._join_type = join_type
        # Reject alias-prefix collisions up front. If a `{alias}_{col}` target
        # name equals an existing source column, the join produces two columns
        # with the same name — ambiguous. The preview-schema dict would
        # silently dedupe it, so check the raw schemas before building it.
        clashes = {
            f"{alias}_{col}" for col in target_table._schema
        } & set(source_table._schema)
        if clashes:
            raise ValueError(
                f"link() alias '{alias}' would create column name(s) "
                f"{sorted(clashes)} that already exist in the source table. "
                f"Choose a different alias."
            )
        # Ask Rust for the joined schema without executing the join — the same
        # build_prefixed_join_schema the join execution path uses, so the
        # {alias}_{col} naming convention has exactly one implementation.
        self._schema = source_table._inner.preview_join_schema(
            target_table._inner, alias
        )
        self._plan: "SeqFrame | None" = None  # cached lazy joined SeqFrame
        self._collected: "SeqFrame | None" = None  # cached executed result

    def _ensure_join_plan(self) -> "SeqFrame":
        """
        Build (once) and return the lazy joined ``SeqFrame``.

        No data is executed here: ``join_prefixed`` produces a DataFusion
        join LogicalPlan that stays lazy until the caller materializes it
        (collect / to_pandas / len / ...). The plan is cached so repeated
        transforms reuse one join node.
        """
        if self._plan is not None:
            return self._plan

        left_key_expr, right_key_expr, join_type = _extract_join_keys(
            self._join_fn,
            self._source._schema,
            self._target._schema,
            self._join_type,
        )

        # Prefix-aliased join: link() namespaces the whole target table as
        # `{alias}_col` (distinct from join()'s Polars-style conflict-only
        # suffix). The executed plan's schema comes from the Rust kernel.
        joined_inner = self._source._inner.join_prefixed(
            self._target._inner,
            left_key_expr,
            right_key_expr,
            join_type,
            self._alias,
        )

        from .core import SeqFrame

        self._plan = SeqFrame._from_inner(joined_inner)
        return self._plan

    def collect(self) -> "SeqFrame":
        """Execute the join and return an in-memory ``SeqFrame`` (SeqFrame.collect
        semantics). The executed result is cached, so repeated calls return
        the same materialized snapshot."""
        if self._collected is None:
            self._collected = self._ensure_join_plan().collect()
        return self._collected

    def show(self, n: int = 10) -> None:
        """Display the joined table (materializes up to ``n`` rows)."""
        self._ensure_join_plan().show(n)

    def __len__(self) -> int:
        """Row count of the joined result (materializes the join)."""
        return len(self._ensure_join_plan())

    def filter(self, predicate: Callable) -> "SeqFrame":
        """
        Filter the joined rows.

        The predicate resolves against the joined schema, so it may reference
        source columns (original names) and linked columns (``{alias}_col``).
        Returns a plain ``SeqFrame``.
        """
        return self._ensure_join_plan().filter(predicate)

    def select(self, *cols: "str | Callable") -> "SeqFrame":
        """
        Select columns from the joined table.

        Selecting source-only columns still goes through the join plan, so
        unmatched rows and one-to-many fan-out are reflected in the result
        (there is no source-only shortcut). The plan stays lazy until a
        terminal operation. Returns a plain ``SeqFrame``.
        """
        return self._ensure_join_plan().select(*cols)

    def derive(self, *args, **kwargs) -> "SeqFrame":
        """Derive columns over the joined table; may reference linked columns.

        Without arguments it adds none and returns the lazy joined table as a
        plain ``SeqFrame``, for the methods this class lacks.
        """
        plan = self._ensure_join_plan()
        # The plan itself: SeqFrame.derive() would rebuild the schema, and the
        # target's non-nullable columns would then refuse a NULL in insert().
        return plan.derive(*args, **kwargs) if args or kwargs else plan

    def sort(self, *key_exprs, **kwargs) -> "SeqFrame":
        """Sort the joined table (after the join, not the source)."""
        return self._ensure_join_plan().sort(*key_exprs, **kwargs)

    def slice(self, offset: int, length: int) -> "SeqFrame":
        """Slice the joined rows (offset + length, over the joined result)."""
        return self._ensure_join_plan().slice(offset, length)

    def distinct(self, key_fn: Callable | None = None) -> "SeqFrame":
        """Deduplicate the joined rows."""
        plan = self._ensure_join_plan()
        return plan.distinct() if key_fn is None else plan.distinct(key_fn)

    def link(
        self,
        target_table: "SeqFrame",
        on: Callable,
        as_: "str | None" = None,
        join_type: str = "inner",
        *,
        alias: "str | None" = None,
    ) -> "LinkedTable":
        """
        Chain another link on top of this one.

        The new link's source is this link's joined plan, so its ``on``
        condition may reference this link's ``{alias}_col`` columns and its
        schema is computed from the real joined plan.

        Args:
            target_table: The table to link to
            on: Lambda specifying the equi-join condition
            as_: Prefix for the new target's columns
            join_type: One of "inner", "left", "right", "full". Default: "inner"
            alias: Alias for as_ — pass exactly one of as_/alias (matches
                ``SeqFrame.link``).

        Returns:
            A new ``LinkedTable`` layered on the current join plan.

        Raises:
            TypeError: If the join condition is invalid, or tests a value
                against None with ``is`` / ``is not`` (filter nulls before or
                after the link instead). Raised here, as by ``SeqFrame.link``,
                not when the join plan is first built.
        """
        if alias is not None and as_ is not None:
            raise ValueError("Pass either as_ or alias, not both")
        if alias is not None:
            as_ = alias
        if as_ is None:
            raise ValueError("link() requires an alias: pass alias='name' (or as_='name')")
        if join_type not in {"inner", "left", "right", "full"}:
            raise ValueError(
                f"Invalid join_type '{join_type}'. Must be one of: "
                "{'inner', 'left', 'right', 'full'}"
            )
        base = self._ensure_join_plan()
        return LinkedTable(base, target_table, on, as_, join_type)
