from typing import TYPE_CHECKING, Callable

from ._typing import JoinHow

if TYPE_CHECKING:
    from .core import SeqFrame


class LinkedTable:
    _schema: dict[str, str]
    _join_type: str
    _source: SeqFrame
    _target: SeqFrame
    _alias: str
    def __init__(
        self,
        source_table: SeqFrame,
        target_table: SeqFrame,
        join_fn: Callable,
        alias: str,
        join_type: JoinHow = ...,
    ) -> None: ...
    def _ensure_join_plan(self) -> SeqFrame: ...
    def collect(self) -> SeqFrame: ...
    def __len__(self) -> int: ...
    def show(self, n: int = ...) -> None: ...
    def filter(self, predicate: Callable) -> SeqFrame: ...
    def select(self, *cols: str | Callable) -> SeqFrame: ...
    def derive(self, *args: Callable, **kwargs: Callable) -> SeqFrame: ...
    def sort(self, *key_exprs: str | Callable, **kwargs: object) -> SeqFrame: ...
    def slice(self, offset: int, length: int) -> SeqFrame: ...
    def distinct(self, key_fn: Callable | None = ...) -> SeqFrame: ...
    def link(
        self,
        target_table: SeqFrame,
        on: Callable,
        as_: str | None = ...,
        join_type: JoinHow = ...,
        *,
        alias: str | None = ...,
    ) -> LinkedTable: ...
