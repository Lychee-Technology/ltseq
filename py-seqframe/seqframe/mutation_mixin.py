"""Copy-on-write row-level mutation operations for SeqFrame.

Delegates to Rust-native implementations for maximum performance.
All operations return new SeqFrame instances — the original is never modified.
"""

from typing import Any, Callable, Mapping, TYPE_CHECKING

from ._draws import stage_draws, unstage
from ._typing import SeqFrameLike
from .exceptions import ColumnNotFoundError
from .expr.core_types import _encode_literal

if TYPE_CHECKING:
    from .core import SeqFrame


def _literal_values(
    schema: Mapping[str, str], values: Mapping[Any, Any]
) -> dict[Any, dict[str, Any]]:
    """Each value as the typed payload a literal in a lambda is sent as (#194).

    The engine decodes it as it decodes an expression literal and places it
    into the column's type, so a value written here means what the same
    value means in a filter. A value of a type no literal has raises here,
    naming the column. Every key is checked against ``schema`` first, so a
    key that is not a column raises ``ColumnNotFoundError`` whatever the
    values are.
    """
    for name in values:
        if name not in schema:
            raise ColumnNotFoundError(
                f"Column '{name}' not found in schema. "
                f"Available columns: {list(schema)}"
            )
    payloads = {}
    for name, value in values.items():
        try:
            payload = _encode_literal(value, membership_hint=False)
        except TypeError as error:
            raise TypeError(f"column {name!r}: {error}") from None
        except ValueError as error:
            raise ValueError(f"column {name!r}: {error}") from None
        payloads[name] = {"type": "Literal", **payload}
    return payloads


class MutationMixin(SeqFrameLike):
    """Mixin providing copy-on-write row mutation operations for SeqFrame."""

    def insert(self, pos: int, row_dict: dict[str, Any]) -> "SeqFrame":
        """
        Insert a row at the given 0-based position (copy-on-write).

        If pos is beyond the end of the table it is clamped to the table length
        (appending).  Negative pos is clamped to 0.

        Args:
            pos: 0-based insertion index
            row_dict: Dict mapping column names to values for the new row.
                A column without a value is NULL. Each value is a literal,
                read as the same value in a lambda is, and must be exact in
                the column's type, which never changes.

        Returns:
            New SeqFrame with the row inserted; the original is unchanged.

        Raises:
            TypeError: ``row_dict`` is not a mapping, or a value's type is not
                a supported literal type.
            ValueError: A key is not a column (``ColumnNotFoundError``, raised
                before any value is checked), or the column cannot hold a
                value exactly: ``1.5`` or ``True`` for an integer column,
                ``Decimal("1.234")`` for ``decimal(5, 2)``, ``1e39`` for a
                ``float32`` column, a number for a date or string column.

        Example:
            >>> t2 = t.insert(0, {"id": 99, "name": "Alice"})   # prepend
            >>> t2 = t.insert(len(t), {"id": 99, "name": "Bob"}) # append
        """
        from .core import SeqFrame

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )

        if not isinstance(row_dict, Mapping):
            raise TypeError(
                f"insert() takes a dict of column values, got {type(row_dict).__name__}"
            )
        result_inner = self._inner.insert_row(pos, _literal_values(self._schema, row_dict))
        result = SeqFrame._from_inner(result_inner)
        return result

    def delete(self, predicate_or_pos: Callable | int) -> "SeqFrame":
        """
        Delete rows matching a predicate or the single row at a 0-based index.

        Args:
            predicate_or_pos:
                - callable: delete the rows where the predicate is TRUE. A row
                  where it is FALSE or NULL is kept, so ``delete(p)`` is not
                  ``filter(~p)``, which drops the NULL rows too. The predicate
                  is evaluated once per row. When it gives each row the same
                  value every time it runs, ``t.delete(p)`` and
                  ``t.filter(p)`` together hold every row of ``t``, each row
                  in exactly one of them. A volatile predicate, such as one
                  calling ``rand()``, draws anew in each query, so a row can
                  be in both results or in neither.
                - int: delete the row at that 0-based position (silently ignored if out of range)

        Returns:
            New SeqFrame with row(s) removed; the original is unchanged.

        Example:
            >>> t = SeqFrame.from_dict({"id": [1, 2, 3], "status": ["active", None, "expired"]})
            >>> t.delete(lambda r: r.status == "expired").to_dicts()   # keeps the NULL status
            [{'id': 1, 'status': 'active'}, {'id': 2, 'status': None}]
            >>> t2 = t.delete(0)   # remove first row
        """
        from .core import SeqFrame

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )

        if callable(predicate_or_pos):
            # Capture the user's predicate directly (so the `is None` rewrite
            # and its guidance apply) and negate the captured expression;
            # wrapping the predicate in another lambda would bypass both.
            expr_dict = self._capture_expr(predicate_or_pos)
            if expr_dict.get("type") == "Dict":
                raise TypeError(
                    "delete() predicate must return a boolean expression, "
                    "got a dict"
                )
            # Keep the rows where the predicate is FALSE or NULL (#265):
            # NOT p alone is NULL where p is, and a filter drops those rows.
            # p IS NOT TRUE keeps them and evaluates p once per row, so a
            # volatile predicate (rand()) deletes exactly the rows where its
            # one draw is TRUE; NOT p OR p IS NULL drew twice. It also
            # accepts a dictionary-encoded Boolean, where DataFusion cannot
            # fold NOT coalesce(p, false), and refuses a non-Boolean p, as
            # NOT p does.
            negated = {
                "type": "Call",
                "func": "is_not_true",
                "args": [],
                "kwargs": {},
                "on": expr_dict,
            }
            # One value per row for each rand() (#298).
            staged, (negated,), draws = stage_draws(self._inner, [negated])
            return SeqFrame._from_inner(unstage(staged.filter(negated), draws))

        # integer positional delete — delegate to Rust
        pos = int(predicate_or_pos)
        result_inner = self._inner.delete_rows(pos)
        result = SeqFrame._from_inner(result_inner)
        return result

    def update(self, predicate: Callable, **updates: Any) -> "SeqFrame":
        """
        Conditionally update column values where predicate is True (copy-on-write).

        For each (column, new_value) pair: the column becomes
        ``if_else(predicate(r), new_value, old_column_value)``.

        Args:
            predicate: Lambda returning a boolean expression (same style as filter())
            **updates: Keyword arguments mapping column_name -> new_value. Each
                value is a literal, written under the rules of ``insert``;
                expressions are not supported.

        Returns:
            New SeqFrame with matching rows updated; the original is unchanged.

        Raises:
            TypeError, ValueError: As for ``insert``.

        Example:
            >>> t2 = t.update(lambda r: r.age > 65, discount=0.2)
            >>> t2 = t.update(lambda r: r.status == "old", status="archived")
        """
        from .core import SeqFrame

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )

        if not updates:
            from .core import SeqFrame

            result = SeqFrame._from_inner(self._inner)
            return result

        expr_dict = self._capture_expr(predicate)
        values = _literal_values(self._schema, updates)
        # The predicate is written once per updated column; each copy reads
        # the same draw of a rand() in it (#298).
        staged, (expr_dict,), draws = stage_draws(self._inner, [expr_dict])
        result_inner = unstage(staged.conditional_update(expr_dict, values), draws)
        result = SeqFrame._from_inner(result_inner)
        return result

    def modify(self, pos: int, **updates: Any) -> "SeqFrame":
        """
        Modify specific columns in the single row at 0-based position pos (copy-on-write).

        Silently ignored if pos is out of range; the values are checked either way.

        Args:
            pos: 0-based row index
            **updates: Keyword arguments mapping column_name -> new_value. Each
                value is a literal, written under the rules of ``insert``.

        Returns:
            New SeqFrame with the row modified; the original is unchanged.

        Raises:
            TypeError, ValueError: As for ``insert``.

        Example:
            >>> t2 = t.modify(0, status="active", score=100)
        """
        from .core import SeqFrame

        if not self._schema:
            raise ValueError(
                "Schema not initialized. Call read_csv() first to populate the schema."
            )

        result_inner = self._inner.modify_row(pos, _literal_values(self._schema, updates))
        result = SeqFrame._from_inner(result_inner)
        return result
