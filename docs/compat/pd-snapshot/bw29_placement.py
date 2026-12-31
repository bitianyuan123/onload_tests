"""Change only the submitting thread, after all native readers have started."""

from contextlib import contextmanager
import os
from pathlib import Path

from probe_pd import require


def readers():
    result = []
    for p in Path("/proc/self/task").iterdir():
        try:
            if (p / "comm").read_text().strip() == "ds-row-reader":
                result.append(int(p.name))
        except FileNotFoundError:
            continue
    return sorted(result)


@contextmanager
def placed(caller, cpus, *, allow_overlap=False):
    allowed = os.sched_getaffinity(0)
    require(cpus and len(set(cpus)) == len(cpus) and set(cpus) <= allowed, "invalid reader CPU mask")
    require(caller is None or caller in allowed, "caller outside allowed mask")
    require(allow_overlap or caller not in cpus, "caller shares a reader CPU")
    ids = readers()

    def verify():
        require(
            len(ids) == len(cpus) and {tuple(os.sched_getaffinity(t)) for t in ids} == {(i,) for i in cpus},
            "reader affinity mismatch",
        )
        if caller is not None:
            require(os.sched_getaffinity(0) == {caller}, "caller CPU changed")

    try:
        if caller is not None:
            os.sched_setaffinity(0, {caller})
        verify()
        yield ids
        require(readers() == ids, "reader set changed")
        verify()
    finally:
        if caller is not None:
            os.sched_setaffinity(0, allowed)
