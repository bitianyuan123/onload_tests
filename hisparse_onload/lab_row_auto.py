"""Causal, session-local route selection for drained C4 decode steps."""

from collections import deque

MAPPED = ("mapped", "direct", "hybrid")
CACHED = ("compact", *MAPPED)


def routes(placement, requested, cuda):
    if requested is None:
        return ("off", "compact") if placement == "remote" else ("off",)
    names = requested.split(",")
    if len(set(names)) != len(names) or any(n not in CACHED for n in names):
        raise ValueError("row routes must be distinct compact,mapped,direct,hybrid choices")
    if not cuda and any(n in MAPPED for n in names):
        raise ValueError("mapped, direct and hybrid require CUDA")
    return ("off", *names)


def _robust(values):
    ordered = sorted(values)
    trim = len(ordered) // 10
    return sum(ordered[trim:len(ordered)-trim]) // (len(ordered) - 2 * trim)


class AutoRows:
    """One observer per replay session. No background probes or additional data reads."""

    def __init__(self, placement, requested, cuda, budget, epoch=16):
        self.routes = routes(placement, requested, cuda)
        if type(epoch) is not int or type(budget) is not int or not 4 <= epoch <= 256 or budget < 584:
            raise ValueError("expected a positive C4 capacity and 4..256 steps per epoch")
        self.placement, self.cuda = placement, cuda
        self.epoch, self.budget = epoch, budget
        self.current = "off"
        self.history = deque(maxlen=64)
        self.samples, self.costs = [], {}
        self.completed = self.windows = self.switches = self.hold = 0
        self.hits = self.cold = self.visible = self.management = self.placed = 0

    def note(self, counters, unique):
        self.hits += counters.get("row_cache_hits", 0)
        self.cold += counters.get("row_cache_misses", 0) if self.current != "off" else unique
        self.visible += counters.get("read_direct_visible_ns", 0)
        self.management += counters.get("row_cache_plan_ns", 0) + counters.get("row_cache_assemble_ns", 0)
        self.placed += counters.get("row_cache_direct_rows", 0)

    def _measure(self):
        # Keep cold and switch steps in the external benchmark. Train on the remaining steps.
        rows = self.samples[1:]
        hits, cold, visible, overhead, placed, onload, through = zip(*rows)
        n = len(rows)
        return dict(rows=(sum(hits) + sum(cold)) / n, hit=sum(hits) / (sum(hits) + sum(cold)),
                    visible_ns=_robust(visible), management_ns=_robust(overhead),
                    onload_ns=_robust(onload), score_ns=_robust(through if self.cuda else onload),
                    p90_ns=sorted(onload)[(9*n-1)//10], cold=sum(cold), direct=sum(placed))

    @staticmethod
    def _eligible(route, base, item):
        margin = max(2000, base["onload_ns"] // 20)
        return (0.75 * base["rows"] <= item["rows"] <= 1.25 * base["rows"]
                and item["hit"] > 0 and item["visible_ns"] < base["visible_ns"]
                and item["score_ns"] + margin < base["score_ns"]
                and item["p90_ns"] <= base["p90_ns"] * 1.10
                and (route != "direct" or item["direct"] > 0)
                and (route != "hybrid" or item["cold"] > 0))

    def _decide(self, item):
        if self.hold:
            self.hold -= 1
            before = self.costs[self.current]
            drift = (not 0.67 * before["rows"] <= item["rows"] <= 1.5 * before["rows"]
                     or item["score_ns"] > before["score_ns"] * 1.35
                     or self.current != "off" and (not item["hit"] or item["hit"] + 0.2 < before["hit"]))
            if drift or not self.hold:
                self.hold = 0
                self.costs.clear()
                return "off", "drift" if drift else "refresh"
            return self.current, "hold"
        self.costs[self.current] = item
        if len(self.costs) < len(self.routes):
            return self.routes[len(self.costs)], "probe"
        base = self.costs["off"]
        candidates = [name for name in self.routes[1:] if self._eligible(name, base, self.costs[name])]
        if not candidates:
            self.hold = 4
            return "off", "no_gain"
        self.hold = 8
        return min(candidates, key=lambda name: self.costs[name]["score_ns"]), "gain"

    def complete(self, onload_ns, through_ns):
        if not (self.hits + self.cold):
            return self.current
        self.completed += 1
        self.samples.append((self.hits, self.cold, self.visible, self.management, self.placed,
                             onload_ns, through_ns))
        self.hits = self.cold = self.visible = self.management = self.placed = 0
        length = min(self.epoch, 6) if self.current == "off" and not self.hold else self.epoch
        if len(self.samples) < length:
            return self.current
        self.windows += 1
        item = self._measure()
        self.samples.clear()
        previous = self.current
        self.current, why = self._decide(item) if len(self.routes) > 1 else ("off", "local")
        self.switches += int(self.current != previous)
        self.history.append(dict(completed=self.completed, route=previous, next=self.current, reason=why, **item))
        return self.current

    def snapshot(self):
        return dict(placement=self.placement, routes=list(self.routes), current=self.current,
                    epoch=self.epoch, budget_bytes=self.budget, completed=self.completed, switches=self.switches,
                    windows=self.windows, decisions=list(self.history), decision_drops=self.windows-len(self.history),
                    score="through_attention" if self.cuda else "onload")


def audit_steps(summary, rows):
    """Replay route selection and check each step against independent transport counters."""
    evidence = summary["row_auto"]
    gpu = summary["device"] == "cuda"
    approved = evidence["routes"]
    requested = ",".join(approved[1:]) or None
    policy = AutoRows(summary["placement"], requested, gpu, evidence["budget_bytes"], evidence["epoch"])
    if list(policy.routes) != approved or bool(summary.get("row_cache")) != (len(approved) > 1):
        raise ValueError("automatic route capabilities do not match the cache")
    if len(approved) > 1:
        cache = summary["row_cache"]
        if (cache["engine"] != "native" or cache["capacity_rows"] != policy.budget // 584
                or cache["held_rows"]):
            raise ValueError("invalid automatic cache snapshot")
    for row in rows:
        m = row["metrics"]

        def get(key):
            return m.get(key, 0)

        used = {name: get("row_auto_" + name + "_tiles") for name in ("off", *CACHED)}
        route = policy.current
        count = used.pop(route)
        hits, cold = get("row_cache_hits"), get("row_cache_misses")
        bypass = get("row_auto_bypass_rows")
        admitted, placed = get("row_cache_admissions"), get("row_cache_direct_rows")
        copied, retained = get("row_cache_hit_copy_bytes"), get("row_cache_reused_bytes")
        mapped = route in MAPPED
        if (any(used.values()) or count < 0 or min(hits, cold, bypass, copied, retained) < 0
                or bool(count) != bool(hits + cold + bypass)
                or not 0 <= placed <= admitted <= cold or (placed and route != "direct")
                or count != get("row_cache_tiles") + (get("direct_transfers") if route == "off" else 0)
                or (route == "off" and (hits or cold or get("row_cache_tiles")))
                or (route != "off" and bypass) or (cold + bypass) * 584 != get("direct_bytes")
                or copied + retained != (0 if mapped else hits * 584)
                or get("row_cache_fill_copy_bytes") != (admitted - placed) * 584):
            raise ValueError("inconsistent automatic cache and bypass counters")
        if gpu:
            hybrid = route == "hybrid"
            fused = summary["runtime"]["fuse_h2d"] and not mapped
            cold_bytes = get("direct_bytes") if hybrid else 0
            h2d = cold_bytes if mapped else (bypass + cold + hits) * 584 + get("read_direct_descriptor_bytes")
            calls = get("direct_transfers") if hybrid else 0
            selected = get("read_selected_bytes") - get("read_tail_pages") * 584
            if (get("read_direct_descriptor_bytes") != (selected // 584) * 48
                    or get("read_lab_mapped_launches") != (count if mapped else 0)
                    or get("read_lab_mapped_payload_bytes") != (selected if mapped else 0)
                    or get("read_lab_mapped_fallback_batches")
                    or get("read_lab_hybrid_tiles") != (count if hybrid else 0)
                    or get("read_lab_hybrid_calls") != calls or get("read_lab_hybrid_cold_bytes") != cold_bytes
                    or get("read_direct_h2d_bytes") != h2d
                    or get("read_direct_fused_h2d_calls") != (count if fused else 0)
                    or get("read_direct_h2d_calls") != (calls if mapped else count * (1 if fused else 2))
                    or summary["pipeline"] != "sync" and get("direct_slot_completions") != count):
                raise ValueError("incomplete automatic GPU transfer evidence")
        if len(approved) > 1:
            decision = get("row_auto_decision_ns")
            if (not 0 <= decision <= row["attention_and_drain_ns"]
                    or not 0 <= m["row_auto_drain_ns"] <= row["attention_and_drain_ns"] - decision):
                raise ValueError("invalid route decision latency")
            policy.note(m, bypass)
            policy.complete(row["onload_ns"], row["onload_ns"] + m["row_auto_drain_ns"])
    if policy.snapshot() != evidence:
        raise ValueError("route decision log does not reproduce from completed steps")
