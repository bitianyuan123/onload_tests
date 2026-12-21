"""Holder-authorized A-side BAR1 mappings used only for local URMA READ destinations."""

from dataclasses import dataclass
from mmap import PAGESIZE

from .ops import DrainError, _quarantined
from .registered_transport import BindRejected, BindUnsupported, _confirm_release
from .urma_read_segments import _Bar1Slices


@dataclass(frozen=True, slots=True, repr=False)
class Bar1Window:
    """One stable linear alias. release owns the holder lease until all local registrations are gone."""

    device: object
    generation: int
    cuda_base: int
    mapped_va: int
    nbytes: int
    release: object


def _valid_range(base, size):
    return type(base) is int and type(size) is int and 0 < size and 0 < base < (1 << 64) - size


def _overlap(a, n, b, m):
    return a < b + m and b < a + n


def _return_window(window):
    try:
        _confirm_release(window.release)
    except BaseException as exc:
        _quarantined.append(window)
        raise DrainError("BAR1 holder release unconfirmed") from exc


class Bar1ReadPool:
    """Connection-scoped registrations, serialized with session open/close by NativePullBinder."""

    def __init__(self, importer, mapper, budget):
        if not callable(mapper) or type(budget) is not int or not PAGESIZE <= budget < 1 << 64:
            raise ValueError("local BAR1 READ requires a mapper and a registered-byte budget")
        self.importer = importer
        self.mapper = mapper
        self.budget = budget
        self.regions = []
        self.charged = self.registrations = self.hits = 0

    def stats(self):
        return dict(pull_bar1_registrations=self.registrations, pull_bar1_window_hits=self.hits,
                    pull_bar1_windows=len(self.regions), pull_bar1_registered_bytes=self.charged)

    def _install(self, window, target, generation):
        if not isinstance(window, Bar1Window) or not callable(window.release):
            _quarantined.append(window)
            raise DrainError("missing BAR1 holder release")
        if any(region.guard is window for region in self.regions):
            raise BindRejected("mapper returned an already owned BAR1 loan")
        try:
            start, size = target.data_ptr(), target.nbytes
            if (type(window.generation) is not int or window.generation != generation
                    or window.device != target.device or not _valid_range(window.cuda_base, window.nbytes)
                    or not _valid_range(window.mapped_va, window.nbytes)
                    or window.mapped_va % PAGESIZE or window.nbytes % PAGESIZE
                    or _overlap(window.cuda_base, window.nbytes, window.mapped_va, window.nbytes)
                    or start < window.cuda_base or start + size > window.cuda_base + window.nbytes):
                raise BindRejected("invalid BAR1 identity, bounds or alignment")
            for region in self.regions:
                other = region.guard
                if (_overlap(window.mapped_va, window.nbytes, other.mapped_va, other.nbytes)
                        or (window.device == other.device
                            and _overlap(window.cuda_base, window.nbytes, other.cuda_base, other.nbytes))):
                    raise BindRejected("overlapping BAR1 holder windows")
            if self.importer.charge(window.nbytes) > self.budget - self.charged:
                raise BindRejected("BAR1 registered-byte budget exhausted")
            region = self.importer._register_bar1(window)
        except DrainError:
            raise
        except BaseException:
            _return_window(window)
            raise
        region.target = target
        self.regions.append(region)
        self.charged += region.registered_bytes
        self.registrations += len(region.handles)
        return region

    def destinations(self, target, *, stream, rails, generation):
        start, size = target.data_ptr(), target.nbytes
        if not _valid_range(start, size):
            raise BindRejected("invalid GPU READ address")
        for region in self.regions:
            window = region.guard
            if (window.device == target.device and window.cuda_base <= start
                    and start + size <= window.cuda_base + window.nbytes):
                self.hits += 1
                break
            if window.device == target.device and _overlap(start, size, window.cuda_base, window.nbytes):
                raise BindRejected("GPU target crosses a registered BAR1 window")
        else:
            try:
                window = self.mapper(target, stream=stream, rails=rails, generation=generation)
            except (BindRejected, BindUnsupported):
                raise
            except BaseException as exc:
                raise DrainError("BAR1 mapping outcome unknown") from exc
            region = self._install(window, target, generation)
        return _Bar1Slices(region, start - window.cuda_base, size)

    def close(self):
        while self.regions:
            region = self.regions[-1]
            region.revoke_and_drain()
            _return_window(region.guard)
            self.charged -= region.registered_bytes
            self.regions.pop()
