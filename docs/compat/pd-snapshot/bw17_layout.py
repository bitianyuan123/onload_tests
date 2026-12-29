"""Fixed-width, one READ per row. Page size here describes address generation only."""
from functools import lru_cache

ORDERS = ("random", "bucket", "sorted")
FIELDS = ("page_kib", "page_count", "unique_rows", "page_order")


def add_options(parser):
    parser.add_argument("--page-kib", type=int, choices=(4, 64), default=0)
    parser.add_argument("--page-count", type=int, default=0)
    parser.add_argument("--unique-rows", type=int, default=0)
    parser.add_argument("--page-order", choices=ORDERS, default="random")


def enabled(a):
    return bool(getattr(a, "page_kib", 0) or getattr(a, "page_count", 0)
                or getattr(a, "unique_rows", 0) or getattr(a, "page_order", "random") != "random")


def validate(a, rows, slots, width):
    n, count, kib = a.unique_rows, a.page_count, a.page_kib
    if not (kib in (4, 64) and 1 <= width <= 1024 and 0 < count <= n <= rows <= 65536
            and not n & (n - 1) and rows % n == 0 and n <= count*kib and slots >= rows
            and slots <= 1 << 24 and slots >= count*kib and not slots & (slots - 1)
            and a.page_order in ORDERS):
        raise ValueError("invalid page experiment: need power-of-two unique rows dividing each burst, "
                         "one or more rows per selected page, 1024 B per slot, and sufficient source slots")


def permute(i, n, seed):
    shift = 1 + (n.bit_length()-1)//2
    x = (i+seed) % n
    x = ((x ^ (x >> shift))*0x85ebca6b) % n
    x = (((x ^ (x >> shift)) + (seed >> 8))*0xc2b2ae35) % n
    return x ^ (x >> shift)


def positions(slots, kib, count, n, order, seed):
    def slot(i):
        return permute(i % count, slots//kib, seed ^ 0x9e3779b9)*kib + i//count
    if order == "random":
        return [slot(permute(i, n, seed)) for i in range(n)]
    pos = [slot(i) for rank in range(count) for i in range(rank, n, count)]
    return sorted(pos) if order == "sorted" else pos


@lru_cache(maxsize=128)
def expected(slots, kib, count, n, order, seed):
    pos = positions(slots, kib, count, n, order, seed)
    checksum = 0
    for i in pos:
        checksum = ((checksum ^ i)*1099511628211) % (1 << 64)
    return dict(page_kib=kib, page_count=count, unique_rows=n, page_order=order,
                sequence=f"{checksum:016x}", page_runs=1+sum(a//kib != b//kib for a,b in zip(pos,pos[1:])))
