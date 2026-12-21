"""Cost-gated row admission and hot/cold scheduling. All costs are integer nanoseconds."""

from dataclasses import dataclass, fields


def runs(consumers, hits):
    total = cold = 0
    for key in consumers:
        page, row = key
        prev = page, row - 1
        adjacent = row and prev in consumers
        for segment in page.layout.segments:
            continuous = adjacent and segment.stride == segment.length
            total += int(not continuous)
            if key not in hits:
                cold += int(not continuous or prev in hits)
    return total, cold


@dataclass(frozen=True, slots=True)
class Costs:
    cold_fixed_ns: int = 12000
    run_ns: int = 320
    cold_bytes_per_us: int = 10000
    hot_fixed_ns: int = 4000
    hot_bytes_per_us: int = 12000
    overlap_ns: int = 3500
    admission_ns: int = 550
    margin_ns: int = 1000
    scratch_slots: int = 0
    sample_every: int = 16
    max_reread_bytes: int = 0

    def __post_init__(self):
        for f in fields(self):
            n = getattr(self, f.name)
            if type(n) is not int or not 0 <= n < 1 << 40:
                raise ValueError(f"invalid row policy {f.name}")
        if not self.cold_bytes_per_us or not self.hot_bytes_per_us or not self.sample_every:
            raise ValueError("positive bandwidth and sampling interval required")


class RowPolicy:
    def __init__(self, config, *, direct):
        if type(config) is not dict:
            raise ValueError("adaptive must be a cost mapping")
        self.cost = c = Costs(**config)
        if (direct and c.scratch_slots) or (not direct and c.max_reread_bytes):
            raise ValueError("scratch is staged only, reread allowance is RH2D only")
        self.direct = direct
        self.since_sample = c.sample_every - 1
        self.last_skipped = ()

    def choose(self, consumers, hits, admit, counts, engine, can_overlap, scratch):
        c = self.cost
        skipped, self.last_skipped = self.last_skipped, ()
        n = len(consumers) - len(hits)
        if not n:
            counts["row_policy_hot"] = 1
            return "serial"
        all_runs, cold_runs = (engine.features(consumers, hits) if hasattr(engine, "features") else runs(consumers, hits))
        counts["row_source_runs"] = all_runs
        counts["row_cold_runs"] = cold_runs
        remote = counts["row_selected_bytes" if self.direct else "row_unique_bytes"]
        local = counts["row_hit_bytes" if self.direct else "row_unique_hit_bytes"]
        cold_ns = c.cold_fixed_ns + c.run_ns * cold_runs + (remote - local) * 1000 // c.cold_bytes_per_us
        hot_ns = c.hot_fixed_ns + counts["row_hit_bytes"] * 1000 // c.hot_bytes_per_us if hits else 0
        # The fixed hot launch can be hidden on direct reads. Staged splitting adds a launch.
        hidden = min(cold_ns, hot_ns if self.direct else max(0, hot_ns - c.hot_fixed_ns))
        gain = hidden - c.overlap_ns
        overlap = bool(hits and can_overlap and gain > c.margin_ns)
        counts["row_estimated_cold_ns"] = cold_ns
        counts["row_estimated_hot_ns"] = hot_ns
        sample = False
        if admit:
            self.since_sample += 1
            repeat = bool(skipped and len(admit) == len(skipped) and tuple(admit) == skipped)
            if repeat:
                counts["row_policy_reheat"] = 1
            if self.since_sample >= c.sample_every or repeat:
                self.since_sample = 0
                sample = True
                counts["row_policy_sample"] = 1
        if self.direct and hits and not sample and local <= c.max_reread_bytes:
            full_ns = c.cold_fixed_ns + c.run_ns * all_runs + remote * 1000 // c.cold_bytes_per_us
            if full_ns + c.margin_ns < cold_ns + hot_ns - (gain if overlap else 0):
                if len(admit) <= 256:
                    self.last_skipped = tuple(admit)
                counts["row_policy_bypass"] = 1
                return "bypass"
        if overlap:
            counts["row_parallel_candidates"] = 1
        if admit and not sample:
            saved = local * 1000 // c.cold_bytes_per_us + (all_runs - cold_runs) * c.run_ns
            if len(admit) * c.admission_ns > max(0, saved) + c.margin_ns:
                if self.direct or n <= scratch:
                    if len(admit) <= 256:
                        self.last_skipped = tuple(admit)
                    counts["row_policy_stream"] = 1
                    return "stream"
                counts["row_policy_no_room"] = 1
        route = "parallel" if overlap else "serial"
        counts["row_policy_" + route] = 1
        return route
