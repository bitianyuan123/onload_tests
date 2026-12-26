"""Immutable runs of complete pages with a common owner, reader set and lifetime."""

import os
from functools import lru_cache

from .layout import RowLayout, Segment


def extent_pages():
    value = int(os.getenv("HISPARSE_PD_EXTENT_PAGES", "1"))
    if not 1 <= value <= 256:
        raise ValueError("HISPARSE_PD_EXTENT_PAGES must be in [1, 256]")
    return value


def public_pages():
    value = os.getenv("HISPARSE_PD_PUBLIC_PAGES")
    if value is None:
        return None
    limit = int(value)
    if limit < 0:
        raise ValueError("HISPARSE_PD_PUBLIC_PAGES must be nonnegative")
    return limit


class ExtentLayout(RowLayout):
    """One logical page inside a larger object. Next-page addressing falls outside the object."""


@lru_cache(maxsize=1024, typed=True)
def page_layout(layout, index, count):
    if (
        type(layout) is not RowLayout
        or type(index) is not int
        or type(count) is not int
        or not 0 <= index < count <= 256
    ):
        raise ValueError("invalid page in physical extent")
    if count == 1:
        return layout
    return ExtentLayout(
        layout.page_rows,
        count * layout.page_bytes,
        tuple(Segment(index * layout.page_bytes + s.offset, s.stride, s.length) for s in layout.segments),
    )
