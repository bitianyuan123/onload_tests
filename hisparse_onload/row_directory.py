"""Sparse row residency for immutable, versioned host pages. The caller serializes transitions."""

from collections import OrderedDict
from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class Page:
    scope: object
    ref: object
    version: object
    layout: object
    width: int = field(init=False, compare=False, repr=False)
    _hash: int = field(init=False, compare=False, repr=False)

    def __post_init__(self):
        object.__setattr__(self, "width", sum(s.length for s in self.layout.segments))
        object.__setattr__(self, "_hash", hash((self.scope, self.ref, self.version, self.layout)))

    def __hash__(self):
        return self._hash


class RowDirectory:
    def __init__(self, slots, *, admission_hits=1, protected_percent=75, history_entries=8192,
                 reuse_window_bytes=0, engine=None):
        if any(type(n) is not int or n < 1 for n in (slots, admission_hits, history_entries)):
            raise ValueError("positive slot, history and admission limits required")
        if type(protected_percent) is not int or not 0 <= protected_percent < 100:
            raise ValueError("invalid protected fraction")
        if type(reuse_window_bytes) is not int or reuse_window_bytes < 0:
            raise ValueError("invalid row reuse window")
        self.limit = slots
        self._reserve = getattr(engine, "reserve", None)
        self._publish = getattr(engine, "publish", None)
        self._admit = (getattr(engine, "admit", None)
                       if max(reuse_window_bytes, admission_hits, history_entries) < 1 << 63 else None)
        self.threshold = admission_hits
        self.history_limit = history_entries
        self.window = reuse_window_bytes
        self.protected_limit = slots * protected_percent // 100
        self.pages = {}
        self._recent = OrderedDict()
        self._protected = OrderedDict()
        self._history = OrderedDict()
        self._free = []
        self._next = self._position = 0
        self.evictions = self.distant = 0

    def observe(self, keys):
        """Observe each distinct (page, row) once per demand batch, including fanout."""
        hits, admit = {}, []
        for key in keys:
            page, row = key
            slot = self.pages.get(page, {}).get(row)
            size = page.width
            if slot is not None:
                hits[key] = slot
                self._recent.pop(key, None)
                self._protected[key] = None
                self._protected.move_to_end(key)
                if len(self._protected) > self.protected_limit:
                    self._recent[self._protected.popitem(last=False)[0]] = None
            elif self.threshold == 1:
                admit.append(key)
            else:
                self._miss(key, self._position, size, admit)
            self._position += size
        return hits, admit

    def _miss(self, key, position, size, admit):
        visits, last = self._history.pop(key, (0, position))
        if self.window and position - last > self.window:
            self.distant += 1
            visits = 0
        if visits + 1 >= self.threshold:
            admit.append(key)
        self._history[key] = min(visits + 1, self.threshold), position + size
        if len(self._history) > self.history_limit:
            self._history.popitem(last=False)

    def observe_native(self, engine, consumers):
        hits, misses, pending, counters = engine.partition(
            consumers, self.pages, self._recent, self._protected, self.protected_limit, self.threshold > 1)
        if self.threshold == 1 or not pending:
            admit = pending
        elif self._admit is not None and self._position + counters[1] < 1 << 63:
            admit, distant = self._admit(pending, self._history, self._position, self.window,
                                         self.threshold, self.history_limit)
            self.distant += distant
        else:
            admit = []
            for key, offset in pending:
                self._miss(key, self._position + offset, key[0].width, admit)
        self._position += counters[1]
        return hits, admit, misses, counters

    def _remove(self, key):
        page, row = key
        entry = self.pages[page]
        slot = entry.pop(row)
        if not entry:
            del self.pages[page]
        return slot

    def reserve(self, keys, pinned=()):
        """Withdraw victims before DMA. Reserved slots stay invisible until publish."""
        if self._reserve is not None:
            if type(keys) not in (list, tuple):
                keys = tuple(keys)
            slots, self._next, evicted = self._reserve(
                keys, pinned, self.pages, self._recent, self._protected, self._free, self._next, self.limit)
            self.evictions += evicted
            return slots
        keys = tuple(keys)
        vacancies = self.limit - self._next + len(self._free)
        need = max(0, len(keys) - vacancies)
        if need:
            victims = []
            for queue in (self._recent, self._protected):
                if len(victims) == need:
                    break
                for key in queue:
                    if key not in pinned:
                        victims.append((queue, key))
                        if len(victims) == need:
                            break
            if len(victims) != need:
                raise BufferError("not enough unpinned row slots")
            # Pop reclaimed slots in LRU order so adjacent runs keep ascending addresses.
            for queue, key in reversed(victims):
                del queue[key]
                self._free.append(self._remove(key))
            self.evictions += need
        result = {}
        for key in keys:
            if self._free:
                result[key] = self._free.pop()
            else:
                result[key] = self._next
                self._next += 1
        return result

    def publish(self, reserved):
        if self._publish is not None:
            self._publish(reserved, self.pages, self._recent, self._history)
            return
        for key, slot in reserved.items():
            page, row = key
            self.pages.setdefault(page, {})[row] = slot
            self._recent[key] = None
            self._history.pop(key, None)

    def cancel(self, reserved):
        self._free.extend(reserved.values())

    def discard(self, scope=None, refs=None):
        def selected(page):
            return (scope is None or scope is page.scope) and (refs is None or page.ref in refs)

        for page in tuple(self.pages):
            if selected(page):
                for row, slot in self.pages.pop(page).items():
                    self._recent.pop((page, row), None)
                    self._protected.pop((page, row), None)
                    self._free.append(slot)
        for key in tuple(self._history):
            if selected(key[0]):
                del self._history[key]

    def stats(self):
        return dict(row_resident_pages=len(self.pages), row_resident=len(self._recent) + len(self._protected),
                    row_protected=len(self._protected), row_evictions=self.evictions, row_distant=self.distant,
                    row_history_entries=len(self._history))
