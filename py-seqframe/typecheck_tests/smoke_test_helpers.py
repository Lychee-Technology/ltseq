from seqframe import SeqFrame
from seqframe.grouping.nested_table import NestedTable


t = SeqFrame.from_rows([
    {"region": "East", "sales": 100, "is_active": True},
    {"region": "East", "sales": 200, "is_active": False},
    {"region": "West", "sales": 150, "is_active": True},
])

_schema: dict[str, str] = t._schema
_captured: dict[str, object] = t._capture_expr(lambda r: r.sales > 100)
_from_rows: SeqFrame = SeqFrame._from_rows([], {"id": "Int64"})

grouped: NestedTable = t.group_sorted(lambda r: r.region)
sorted_flag: bool = grouped._is_sorted
