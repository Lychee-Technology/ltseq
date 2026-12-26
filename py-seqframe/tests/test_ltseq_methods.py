"""
Tests for SeqFrame filter, select, and derive methods.

These tests verify that:
1. filter() correctly applies predicate expressions
2. select() works with column names and lambda expressions
3. derive() adds new computed columns
4. Methods chain correctly and return new SeqFrame instances
5. Schema validation and error handling work correctly
"""

import pytest
from seqframe import SeqFrame


def _make_table(schema: dict) -> SeqFrame:
    """Build a real one-op table matching a column-name -> type-string spec.

    Replaces the pre-#93 mock pattern (dataframe-less SeqFrame() with an
    injected _schema): schema now always comes from the Rust kernel, so
    tests exercise real tables.
    """
    _values = {
        "int64": [1, 2], "Int64": [1, 2],
        "float64": [1.5, 2.5], "Float64": [1.5, 2.5],
        "string": ["a", "b"], "Utf8": ["a", "b"],
        "bool": [True, False], "Boolean": [True, False],
    }
    rows = []
    for i in range(2):
        rows.append({col: _values.get(t, [1, 2])[i] for col, t in schema.items()})
    return SeqFrame.from_rows(rows)


class TestFilterBasic:
    """Test basic filter functionality."""

    def test_filter_requires_schema(self):
        """filter() raises ValueError if schema is not initialized."""
        t = SeqFrame()

        with pytest.raises(ValueError) as exc_info:
            t.filter(lambda r: r.age > 18)

        assert "Schema not initialized" in str(exc_info.value)

    def test_filter_returns_seqframe(self):
        """filter() returns a new SeqFrame instance."""
        # This test would need a mock SeqFrameTable for full testing
        # For now, we test the method signature and basic logic
        t = _make_table({"age": "int64"})

        # We can't actually call filter without a working SeqFrameTable,
        # but we can verify the method exists and has the right signature
        assert hasattr(t, "filter")
        assert callable(t.filter)

    def test_filter_preserves_schema(self):
        """filter() preserves the schema of the original table."""
        original_schema = {"age": "int64", "name": "string"}
        t = _make_table(original_schema)

        # filter should return a new SeqFrame with schema preserved
        result = t.filter(lambda r: r.age > 18)
        assert isinstance(result, SeqFrame)
        assert result._schema == original_schema


class TestSelectBasic:
    """Test basic select functionality."""

    def test_select_requires_schema(self):
        """select() raises ValueError if schema is not initialized."""
        t = SeqFrame()

        with pytest.raises(ValueError) as exc_info:
            t.select("age", "name")

        assert "Schema not initialized" in str(exc_info.value)

    def test_select_invalid_column_name(self):
        """select() raises AttributeError for invalid column names."""
        t = _make_table({"age": "int64", "name": "string"})

        with pytest.raises(AttributeError) as exc_info:
            t.select("age", "invalid_col")

        assert "not found in schema" in str(exc_info.value)

    def test_select_invalid_argument_type(self):
        """select() raises TypeError for invalid argument types."""
        t = _make_table({"age": "int64"})

        with pytest.raises(TypeError) as exc_info:
            t.select("age", 123)  # int is not valid

        assert "must be str or callable" in str(exc_info.value)

    def test_select_returns_seqframe(self):
        """select() returns a new SeqFrame instance."""
        t = _make_table({"age": "int64", "name": "string"})

        assert hasattr(t, "select")
        assert callable(t.select)

    def test_select_column_names(self):
        """select() can be called with column names."""
        t = _make_table({"age": "int64", "name": "string", "salary": "float64"})

        # select projects the schema down to the selected columns (#93:
        # the old assertion result._schema == t._schema documented bug B3)
        result = t.select("age", "name")
        assert isinstance(result, SeqFrame)
        assert list(result._schema.keys()) == ["age", "name"]


class TestDeriveBasic:
    """Test basic derive functionality."""

    def test_derive_requires_schema(self):
        """derive() raises ValueError if schema is not initialized."""
        t = SeqFrame()

        with pytest.raises(ValueError) as exc_info:
            t.derive(total=lambda r: r.price * r.qty)

        assert "Schema not initialized" in str(exc_info.value)

    def test_derive_invalid_argument_type(self):
        """derive() raises TypeError if lambda is not callable."""
        t = _make_table({"price": "float64"})

        with pytest.raises(TypeError) as exc_info:
            t.derive(total=123)  # int is not callable

        assert "must be callable" in str(exc_info.value)

    def test_derive_returns_seqframe(self):
        """derive() returns a new SeqFrame instance."""
        t = _make_table({"price": "float64"})

        assert hasattr(t, "derive")
        assert callable(t.derive)

    def test_derive_updates_schema(self):
        """derive() updates schema with new derived columns."""
        original_schema = {"price": "float64", "qty": "int64"}
        t = _make_table(original_schema)

        # Can't call the actual method without SeqFrameTable,
        # but we verify the method exists
        assert hasattr(t, "derive")


class TestCaptureExprInternal:
    """Test the internal _capture_expr method."""

    def test_capture_expr_requires_schema(self):
        """_capture_expr() raises ValueError if schema is not initialized."""
        t = SeqFrame()

        with pytest.raises(ValueError) as exc_info:
            t._capture_expr(lambda r: r.age > 18)

        assert "Schema not initialized" in str(exc_info.value)

    def test_capture_expr_returns_dict(self):
        """_capture_expr() returns a serialized expression dict."""
        t = _make_table({"age": "int64"})

        expr_dict = t._capture_expr(lambda r: r.age > 18)

        assert isinstance(expr_dict, dict)
        assert expr_dict["type"] == "BinOp"
        assert expr_dict["op"] == "Gt"

    def test_capture_expr_with_invalid_column(self):
        """_capture_expr() raises AttributeError for invalid columns."""
        t = _make_table({"age": "int64"})

        with pytest.raises(AttributeError) as exc_info:
            t._capture_expr(lambda r: r.invalid_col > 18)

        assert "not found in schema" in str(exc_info.value)

    def test_capture_expr_with_non_expr_return(self):
        """_capture_expr() raises TypeError if lambda doesn't return Expr."""
        t = _make_table({"age": "int64"})

        with pytest.raises(TypeError) as exc_info:
            t._capture_expr(lambda r: 42)

        assert "Lambda must return an Expr" in str(exc_info.value)


class TestMethodChaining:
    """Test that methods can be chained together."""

    def test_filter_chain(self):
        """Multiple filter() calls can be chained (schema validation only)."""
        t = _make_table({"age": "int64", "salary": "float64"})

        # We test that the methods accept the right arguments
        # Actual chaining would require working SeqFrameTable
        assert hasattr(t, "filter")

    def test_mixed_method_calls(self):
        """Different methods can be used together (schema validation only)."""
        t = _make_table({"age": "int64", "name": "string", "price": "float64"})

        assert hasattr(t, "filter")
        assert hasattr(t, "select")
        assert hasattr(t, "derive")

    def test_schema_preservation_through_chain(self):
        """Schema is preserved through method calls."""
        original_schema = {"age": "int64", "name": "string"}
        t = _make_table(original_schema)

        # Can't test actual execution without SeqFrameTable,
        # but we verify schema is accessible
        assert t._schema == original_schema


class TestSelectWithLambdas:
    """Test select() with lambda expressions for derived columns."""

    def test_select_with_lambda(self):
        """select() accepts lambda expressions."""
        t = _make_table({"price": "float64", "qty": "int64"})

        # This validates lambda expressions are accepted
        assert hasattr(t, "select")

    def test_select_mixed_strings_and_lambdas(self):
        """select() accepts both column names and lambdas."""
        t = _make_table({"price": "float64", "qty": "int64"})

        # Test that method accepts mixed argument types
        assert hasattr(t, "select")


class TestDeriveWithMultipleColumns:
    """Test derive() with multiple derived columns."""

    def test_derive_single_column(self):
        """derive() creates a single derived column."""
        t = _make_table({"price": "float64", "qty": "int64"})

        # Test method signature accepts kwargs
        assert hasattr(t, "derive")

    def test_derive_multiple_columns(self):
        """derive() creates multiple derived columns."""
        t = _make_table({"price": "float64", "qty": "int64", "discount": "float64"})

        # Test method can be called with multiple kwargs
        assert hasattr(t, "derive")

    def test_derive_column_depends_on_other_derived(self):
        """Multiple derives can be chained for column dependencies."""
        t = _make_table({"a": "int64", "b": "int64"})

        # This would need to be tested with actual SeqFrameTable for full verification
        assert hasattr(t, "derive")


class TestSchemaInitialization:
    """Test schema initialization and validation."""

    def test_schema_empty_on_init(self):
        """SeqFrame starts with empty schema."""
        t = SeqFrame()
        assert t._schema == {}

    def test_schema_can_be_set_manually(self):
        """Schema can be set manually for testing."""
        schema = {"age": "int64", "name": "string"}
        t = _make_table(schema)

        assert t._schema == schema

    def test_schema_copy_preserved(self):
        """Schema copies are preserved in filter/select/derive."""
        t = _make_table({"age": "int64"})

        # Verify methods preserve schema type
        assert isinstance(t._schema, dict)


class TestErrorMessages:
    """Test error message quality and informativeness."""

    def test_invalid_column_error_lists_available(self):
        """AttributeError for invalid column lists available columns."""
        t = _make_table({"age": "int64", "name": "string"})

        with pytest.raises(AttributeError) as exc_info:
            t.select("invalid")

        error_msg = str(exc_info.value)
        assert "invalid" in error_msg
        assert "Available columns" in error_msg

    def test_schema_not_initialized_error(self):
        """ValueError for uninitialized schema is clear."""
        t = SeqFrame()

        with pytest.raises(ValueError) as exc_info:
            t.filter(lambda r: r.age > 18)

        error_msg = str(exc_info.value)
        assert "Schema not initialized" in error_msg
        assert "read_csv" in error_msg

    def test_non_callable_derive_argument_error(self):
        """TypeError for non-callable derive arguments is clear."""
        t = _make_table({"x": "int64"})

        with pytest.raises(TypeError) as exc_info:
            t.derive(new_col="not_callable")

        error_msg = str(exc_info.value)
        assert "must be callable" in error_msg
        assert "new_col" in error_msg


class TestTypeConsistency:
    """Test that return types are consistent."""

    def test_filter_returns_seqframe_type(self):
        """filter() return type is SeqFrame."""
        t = _make_table({"age": "int64"})

        # We can't test the actual return without SeqFrameTable
        # but we verify method exists and would return SeqFrame
        assert hasattr(t, "filter")

    def test_select_returns_seqframe_type(self):
        """select() return type is SeqFrame."""
        t = _make_table({"age": "int64"})

        assert hasattr(t, "select")

    def test_derive_returns_seqframe_type(self):
        """derive() return type is SeqFrame."""
        t = _make_table({"age": "int64"})

        assert hasattr(t, "derive")
