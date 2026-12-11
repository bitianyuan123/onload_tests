"""CPU oracle for linear byte rows and explicitly driven transfer completions."""

from collections.abc import Callable, Sequence
from typing import Generic, TypeVar, cast


T = TypeVar("T")


class Completion(Generic[T]):
    """A single-threaded fence. The test driver decides when the work executes."""

    def __init__(self, action: Callable[[], T]):
        self._action: Callable[[], T] | None = action
        self._value: T | None = None
        self._error: Exception | None = None
        self.done = False

    def complete(self) -> T:
        if not self.done:
            action = self._action
            if action is None:
                raise RuntimeError("completion is already executing")
            self._action = None
            try:
                self._value = action()
            except Exception as error:
                self._error = error
            self.done = True
        return self.result()

    def result(self) -> T:
        if not self.done:
            raise RuntimeError("transfer is pending")
        if self._error is not None:
            raise self._error
        return cast(T, self._value)


def write_blocks(bound_write: memoryview, source: bytes) -> Completion[None]:
    """Submit a full-object write, including all bytes of its physical layout."""

    def copy() -> None:
        target = bound_write.cast("B")
        if target.readonly or len(target) != len(source):
            raise ValueError("write requires a writable, exactly sized binding")
        target[:] = source

    return Completion(copy)


def gather_rows(
    bound_read: memoryview,
    hot: bytearray,
    plan: Sequence[tuple[int, int]],
    row_bytes: int,
    *,
    src_stride: int | None = None,
    dst_stride: int | None = None,
) -> Completion[None]:
    """Submit (page-local row, physical hot slot) pairs in linear byte layouts."""
    pairs = tuple(plan)
    source_stride = row_bytes if src_stride is None else src_stride
    hot_stride = row_bytes if dst_stride is None else dst_stride

    def gather() -> None:
        source = bound_read.cast("B")
        if row_bytes <= 0 or source_stride < row_bytes or hot_stride < row_bytes:
            raise ValueError("row width must be positive and fit both strides")

        # Validate the entire wave before modifying any hot slot.
        by_slot: dict[int, int] = {}
        for row, slot in pairs:
            if not isinstance(row, int) or not isinstance(slot, int):
                raise ValueError("row and slot must be integers")
            if row < 0 or row * source_stride + row_bytes > len(source):
                raise ValueError(f"source row {row} exceeds its bound range")
            if slot < 0 or slot * hot_stride + row_bytes > len(hot):
                raise ValueError(f"destination slot {slot} exceeds its bound range")
            if by_slot.setdefault(slot, row) != row:
                raise ValueError(f"conflicting sources for destination slot {slot}")

        for slot, row in by_slot.items():
            start = row * source_stride
            out = slot * hot_stride
            hot[out : out + row_bytes] = source[start : start + row_bytes]

    return Completion(gather)
