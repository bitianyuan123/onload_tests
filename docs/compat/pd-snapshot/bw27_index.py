"""Opt-in caller-thread timings for one Runtime's page and derived index mutations."""

from contextlib import ExitStack
from time import perf_counter_ns, thread_time_ns


class IndexTiming:
    """Times are inclusive. Only the install-only run excludes nested measurement overhead."""

    def __init__(self, source, level="row"):
        if level not in ("install", "row", "sdk"):
            raise ValueError("expected install, row, or sdk index timing")
        self._stack = ExitStack()
        self._stats = {}
        self._layers = []
        self._final = None
        seen = set()
        try:
            for layer in (getattr(source, "primary", source), getattr(source, "local", None)):
                if layer is None or id(layer) in seen:
                    continue
                seen.add(id(layer))
                self._wrap(layer, "install_page", "install_page")
                index = getattr(layer, "_row_index", None)
                self._layers.append((layer, index))
                if level == "install" or index is None or id(index) in seen:
                    continue
                seen.add(id(index))
                self._wrap(index, "set", "row_set")
                self._wrap(index, "erase", "row_erase")
                if callable(getattr(index, "append_local", None)):
                    self._wrap(index, "append_local", "row_append_local")
                if level == "sdk" and id(index.sdk) not in seen:
                    seen.add(id(index.sdk))
                    if callable(getattr(index.sdk, "append_local", None)):
                        self._wrap(index.sdk, "append_local", "sdk_append_local")
                    for method in ("set_local", "set", "erase"):
                        self._wrap(index.sdk, method, "sdk_" + method)
            if not self._layers:
                raise ValueError("index timing requires a DS source")
        except BaseException:
            self.close()
            raise

    def _wrap(self, obj, method, label):
        original = getattr(obj, method)
        if not callable(original) or getattr(original, "_bw27_timed", False):
            raise ValueError(f"invalid or already instrumented method {label}")
        stats = self._stats.setdefault(label, [0, 0, 0, 0, 0])

        def timed(*args, **kwargs):
            cpu, wall = thread_time_ns(), perf_counter_ns()
            try:
                result = original(*args, **kwargs)
            except BaseException:
                stats[3] += 1
                raise
            finally:
                elapsed = perf_counter_ns() - wall
                stats[2] += thread_time_ns() - cpu
                stats[1] += elapsed
                stats[0] += 1
            stats[4] += result is False
            return result

        timed._bw27_timed = True
        own = method in vars(obj)
        value = vars(obj).get(method)

        def restore():
            if vars(obj).get(method) is timed:
                if own:
                    setattr(obj, method, value)
                else:
                    delattr(obj, method)

        setattr(obj, method, timed)
        self._stack.callback(restore)

    def snapshot(self):
        if self._final is not None:
            return dict(self._final)
        metrics = {}
        for label, stats in self._stats.items():
            for unit, value in zip(("calls", "ns", "cpu_ns", "failures", "declines"), stats, strict=True):
                metrics[f"meta_{label}_{unit}"] = value
        metrics.update(
            meta_layers=len(self._layers),
            meta_indexes=sum(idx is not None for _, idx in self._layers),
            meta_indexes_changed=sum(
                getattr(layer, "_row_index", None) is not idx for layer, idx in self._layers
            ),
        )
        return metrics

    def close(self):
        self._stack.close()
        if self._final is None:
            self._final = self.snapshot()
            self._layers.clear()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
